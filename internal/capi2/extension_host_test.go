//go:build !duckdb_capi2_extension

package capi2_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExtensionHostCompilerArguments(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("simulated Windows paths require POSIX filenames")
	}
	dir := t.TempDir()
	compiler := filepath.Join(dir, "toolchain", `C:\msys64\mingw64\bin\gcc.exe`)
	require.NoError(t, os.MkdirAll(filepath.Dir(compiler), 0o755))
	require.NoError(t, os.WriteFile(compiler, []byte(`#!/usr/bin/env bash
printf '%s\n' "$@" > "$BUILD_TEST_ARGS"
`), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go"), []byte(`#!/usr/bin/env bash
case "$*" in
  'env CC') printf '%s\n' "$BUILD_TEST_CC" ;;
  'env GOGCCFLAGS') printf '%s\n' '-ffile-prefix-map=C:\temp\build=C:\src' "'-ffile-prefix-map=C:\Users\John Doe\tmp=/x'" ;;
  'env CGO_CPPFLAGS') printf '%s\n' '"-IC:\Program Files\include"' ;;
  'env CGO_CFLAGS') printf '%s\n' '-O2' ;;
  'env CGO_LDFLAGS') printf '%s\n' '-lstdc++' ;;
  *) exit 1 ;;
esac
`), 0o755))
	argsPath := filepath.Join(dir, "arguments")
	for _, shell := range []string{"bash", "/bin/bash"} {
		t.Run(shell, func(t *testing.T) {
			cmd := exec.Command(shell, "testdata/extension_host/build.sh", "host")
			cmd.Env = append(os.Environ(),
				"PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
				"BUILD_TEST_CC="+compiler, "BUILD_TEST_ARGS="+argsPath,
				"CAPI2_TEST_HOST_LINK_MODE=dynamic",
				`CAPI2_TEST_HOST_LDFLAGS="-LC:\Program Files\DuckDB" -lduckdb`,
			)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			args, err := os.ReadFile(argsPath)
			require.NoError(t, err)
			require.Equal(t, []string{
				`-ffile-prefix-map=C:\temp\build=C:\src`, `-ffile-prefix-map=C:\Users\John Doe\tmp=/x`,
				`-IC:\Program Files\include`, "-O2",
				"-DDUCKDB_V2_API_ALLOW_UNSTABLE=1", "-Iinclude",
				"testdata/extension_host/main.c", "-o", "host",
				`-LC:\Program Files\DuckDB`, "-lduckdb", "-lstdc++",
			}, strings.Split(strings.TrimSuffix(string(args), "\n"), "\n"))
		})
	}
}
