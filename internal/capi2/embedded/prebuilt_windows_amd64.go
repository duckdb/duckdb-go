//go:build !duckdb_use_lib && !duckdb_use_static_lib

package embedded

import _ "go.duckdb.org/libduckdb/windows-amd64"
