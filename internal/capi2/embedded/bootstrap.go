// Package embedded owns direct DuckDB linking and initialization. Loadable
// extensions must not import it.
package embedded

/*
#include "../include/duckdb_v2.h"
// This stable v1 bootstrap signature predates the unstable v2 surface. Do not
// use duckdb_v2_library_version to decide whether v2 calls are safe.
DUCKDB_C_API const char *duckdb_library_version(void);
*/
import "C"

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"sync"
)

//go:embed manifest.json
var manifest []byte

var (
	bootstrapOnce sync.Once
	errBootstrap  error
)

// Bootstrap checks the linked engine before any v2 call and registers embedded
// extensions. It is explicit, concurrent-safe, and caches failures as well as
// success. Importing capi2 does not call DuckDB.
func Bootstrap() error {
	bootstrapOnce.Do(func() {
		errBootstrap = bootstrap()
	})
	return errBootstrap
}

func bootstrap() error {
	var pin struct {
		Version string `json:"duckdb_version"` //nolint:tagliatelle // Matches native artifact metadata.
	}
	if err := json.Unmarshal(manifest, &pin); err != nil {
		return err
	}
	if version := C.GoString(C.duckdb_library_version()); version != pin.Version {
		return fmt.Errorf("capi2: linked DuckDB %s, require %s", version, pin.Version)
	}
	return registerStaticExtensions()
}
