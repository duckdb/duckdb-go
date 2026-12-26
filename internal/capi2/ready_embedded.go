//go:build !duckdb_capi2_extension

package capi2

/*
#cgo !duckdb_use_lib CPPFLAGS: -DDUCKDB_STATIC_BUILD
*/
import "C"

import "github.com/duckdb/duckdb-go/v2/internal/capi2/embedded"

func initializeEnvironment() error { return embedded.Bootstrap() }
