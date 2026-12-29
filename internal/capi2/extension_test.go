//go:build !duckdb_capi2_extension

package capi2_test

import (
	"bytes"
	"fmt"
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
	library := buildExtension(t, dir)
	probeWithoutEngine(t, dir, library)
	image, err := os.ReadFile(library)
	require.NoError(t, err)
	host := buildHost(t, dir)
	platform := extensionPlatform(t)
	const (
		current  = "v2.0.1"
		unstable = "C_STRUCT_UNSTABLE"
		healthy  = "SELECT 19::BIGINT"
	)
	// Steps are SQL and expected-error pairs for the native host, see its main.
	failed := func(message string) func(string) []string {
		// A failed load must leave the host and its borrowed error slot usable.
		return func(load string) []string { return []string{load, message, healthy, ""} }
	}
	callback := func(message string) func(string) []string {
		return func(load string) []string { return []string{load, "", "SELECT capi2_answer()", message, healthy, ""} }
	}
	loaded := func(load string) []string {
		sum := func(rows int) string {
			return fmt.Sprintf("SELECT CASE WHEN sum(capi2_answer()) = 73 * %[1]d THEN 1 ELSE error('wrong sum') END FROM range(%[1]d)", rows)
		}
		// Repeat LOAD on one instance, then load into two more while callbacks
		// run, and call the function from all three.
		return []string{
			load, "", sum(1), "", load, "",
			"--parallel", "3", sum(200000), "", load, "", load, "",
			"--parallel", "3", sum(4099), "", sum(4099), "", sum(4099), "",
		}
	}
	for _, scenario := range []struct {
		mode, version, abi string
		initialized        bool
		steps              func(load string) []string
	}{
		{"success", current, unstable, true, loaded},
		{"handled-error", current, unstable, true, loaded},
		{"wrong-version", "v2.0.0", unstable, false, failed("built specifically for DuckDB version 'v2.0.0'")},
		{"stable-abi", "v2.0.0", "C_STRUCT", false, failed("the V2 C API has no stable surface yet")},
		{"init-panic", current, unstable, true, failed("capi2: initialization panic: prototype init panic")},
		{"stateful-error", current, unstable, true, failed("prototype stateful error")},
		{"init-native-error", current, unstable, true, failed("IO Error: An error was thrown during initialization")},
		{"init-zero-code", current, unstable, true, failed("Invalid Input Error: An error was thrown during initialization")},
		{"registration-failure", current, unstable, true, failed("capi2: Invalid Input Error: Function name cannot be empty")},
		{"callback-panic", current, unstable, true, callback("capi2: scalar panic: prototype callback panic")},
		{"callback-error", current, unstable, true, callback("Invalid Input Error: prototype callback error")},
		{"callback-native-error", current, unstable, true, callback("IO Error: prototype callback failure: capi2: native error")},
		{"callback-zero-code", current, unstable, true, callback("Invalid Input Error: prototype callback failure: capi2: zero-code error")},
	} {
		t.Run(scenario.mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "capi2demo.duckdb_extension")
			footer := extensionFooter(platform, scenario.version, scenario.abi)
			require.NoError(t, os.WriteFile(path, bytes.Join([][]byte{image, footer}, nil), 0o600))
			marker := filepath.Join(t.TempDir(), "initialized")
			cmd := exec.Command(host, scenario.steps("LOAD '"+strings.ReplaceAll(path, "'", "''")+"'")...)
			cmd.Env = append(os.Environ(), "CAPI2_EXTENSION_TEST="+scenario.mode, "CAPI2_EXTENSION_MARKER="+marker)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			require.NotContains(t, string(output), "capi2: cleanup panic")
			if scenario.initialized {
				require.FileExists(t, marker)
			} else {
				require.NoFileExists(t, marker, "rejection must precede dlopen and Go init")
			}
		})
	}
}

// buildExtension builds the Go c-shared extension and checks that it carries
// no DuckDB engine, embedded bootstrap, or v1 bindings of its own.
func buildExtension(t *testing.T, dir string) string {
	t.Helper()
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
	return library
}

// probeWithoutEngine exercises entrypoint acquisition and distinct-host
// rejection with no DuckDB engine in the process.
func probeWithoutEngine(t *testing.T, dir, library string) {
	t.Helper()
	compiler, err := exec.Command("go", "env", "CC").Output()
	require.NoError(t, err)
	probe := filepath.Join(dir, "null-probe")
	args := append(strings.Fields(strings.TrimSpace(string(compiler))), "-DDUCKDB_V2_API_ALLOW_UNSTABLE=1", "-Iinclude", "testdata/extension_null/main.c", "-o", probe)
	if runtime.GOOS == "linux" {
		args = append(args, "-ldl")
	}
	output, err := exec.Command(args[0], args[1:]...).CombinedOutput()
	require.NoError(t, err, "%s", output)
	cmd := exec.Command(probe, library)
	cmd.Env = append(os.Environ(), "CAPI2_EXTENSION_TEST=host-table-probe")
	output, err = cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "NULL get_api returned")
	require.Contains(t, string(output), "distinct host rejected through candidate accessors")
}

// buildHost links a native DuckDB host to the same artifacts as these tests.
// A c-shared library must own the process's only Go runtime. In particular,
// do not load it into this Go test binary (golang/go#65050, golang/go#71099).
func buildHost(t *testing.T, dir string) string {
	t.Helper()
	host := filepath.Join(dir, "extension-host")
	output, err := exec.Command("bash", "testdata/extension_host/build.sh", host).CombinedOutput()
	require.NoError(t, err, "%s", output)
	return host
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
