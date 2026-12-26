//go:build duckdb_capi2_extension

// A real Go c-shared consumer of the internal host-table wrappers.
package main

/*
#include "../../extension.h"

// The loader finds the entrypoint by the file name, capi2demo.duckdb_extension.
CAPI2_EXTENSION_ENTRYPOINT(capi2demo)
*/
import "C"

import (
	"errors"
	"fmt"
	"os"

	"github.com/duckdb/duckdb-go/v2/internal/capi2"
)

func init() {
	// These rejected operations must not enter the uninstalled host table.
	if _, err := capi2.NewEnvironment(); err == nil {
		panic("host-table mode allowed embedded construction")
	}
	for _, e := range []*capi2.Extension{nil, {}} {
		if err := e.RegisterScalar("too_early", func() (int64, error) { return 0, nil }); err == nil {
			panic("unready borrowed handle accepted")
		}
	}
	if marker := os.Getenv("CAPI2_EXTENSION_MARKER"); marker != "" {
		if err := os.WriteFile(marker, []byte("Go initialization ran"), 0o600); err != nil {
			panic(err)
		}
	}
	var previous *capi2.Extension
	capi2.ExtensionMain = func(e *capi2.Extension) error {
		if previous != nil {
			if err := previous.RegisterScalar("escaped", func() (int64, error) { return 0, nil }); err == nil {
				return errors.New("expired borrowed handle accepted")
			}
		}
		previous = e
		switch os.Getenv("CAPI2_EXTENSION_TEST") {
		case "host-table-probe":
			return nil // Engine-free acquisition and distinct-host rejection probe.
		case "init-panic":
			panic("prototype init panic")
		case "stateful-error":
			return &statefulError{}
		case "init-native-error":
			return fmt.Errorf("prototype load failure: %w", &capi2.Error{Code: capi2.IOGeneral, Message: "native error"})
		case "init-zero-code":
			return fmt.Errorf("prototype load failure: %w", &capi2.Error{Message: "zero-code error"})
		case "registration-failure":
			return e.RegisterScalar("", func() (int64, error) { return 0, nil })
		case "handled-error":
			if err := e.RegisterScalar("", func() (int64, error) { return 0, nil }); err == nil {
				return errors.New("invalid registration unexpectedly succeeded")
			}
		}
		return e.RegisterScalar("capi2_answer", func() (int64, error) {
			switch os.Getenv("CAPI2_EXTENSION_TEST") {
			case "callback-panic":
				panic("prototype callback panic")
			case "callback-error":
				return 0, errors.New("prototype callback error")
			case "callback-native-error":
				return 0, fmt.Errorf("prototype callback failure: %w", &capi2.Error{Code: capi2.IOGeneral, Message: "native error"})
			case "callback-zero-code":
				return 0, fmt.Errorf("prototype callback failure: %w", &capi2.Error{Message: "zero-code error"})
			}
			return 73, nil
		})
	}
}

type statefulError struct{ reported bool }

func (e *statefulError) Error() string {
	if e.reported {
		panic("error rendered twice")
	}
	e.reported = true
	return "prototype stateful error"
}

func main() {}
