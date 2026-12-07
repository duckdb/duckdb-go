//go:build duckdb_capi2_extension

package capi2

/*
#cgo CPPFLAGS: -DCAPI2_HOST_TABLE=1
#include <stdlib.h>
#include "extension.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"os"
	"runtime/cgo"
	"sync"
	"unsafe"
)

func initializeEnvironment() error {
	return errors.New("capi2: embedded environments unavailable in host-table mode")
}

// ExtensionMain is set by the prototype's Go main package before its C load
// entrypoint runs. Setting it makes no host calls. Loads are serialized by C.
var ExtensionMain func(*Extension) error

// Extension borrows load-scoped handles and invalidates them before returning
// to the host. It is not copied into callback state. Do not copy this value.
type Extension struct {
	mu      sync.Mutex
	h       C.duckdb_v2_extension_handle
	context C.duckdb_v2_context_handle
}

// RegisterScalar registers a zero-argument BIGINT function. The Go handle is
// owned by a native opaque after transfer, including on registration failure.
// Native code stores an integer token, never a Go pointer, so no Pinner is needed.
func (e *Extension) RegisterScalar(name string, fn func() (int64, error)) error {
	if e == nil {
		return errClosed
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.h == nil || e.context == nil {
		return errClosed
	}
	if fn == nil {
		return errors.New("capi2: nil scalar callback")
	}
	text, err := cString(name, "scalar name")
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(text))
	token := cgo.NewHandle(fn)
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_register_scalar(e.h, e.context, text, C.idx_t(len(name)), C.uintptr_t(token), &info)
	return check(code, &info, "registering scalar")
}

// report populates, but never destroys, the host-owned live error slot.
func report(slot *C.duckdb_v2_error_info_handle, err error) {
	if err == nil {
		return
	}
	errorCode := C.DUCKDB_V2_ERROR(C.DUCKDB_V2_ERROR_INPUT_INVALID)
	var native *Error
	if errors.As(err, &native) && native.Code != Code(C.DUCKDB_V2_ERROR_NONE) {
		errorCode = C.DUCKDB_V2_ERROR(native.Code)
	}
	message := err.Error()
	text := C.CString(message)
	defer C.free(unsafe.Pointer(text))
	if code := C.capi2_report(slot, errorCode, text, C.idx_t(len(message))); code != C.DUCKDB_V2_ERROR_NONE {
		// The host guarantees a live error slot. A violated boundary cannot be
		// reported through another slot, so diagnose it without unwinding C.
		_, _ = fmt.Fprintf(os.Stderr, "capi2: reporting host error failed (%d)\n", code)
	}
}

//export goDuckDBCAPI2Load
func goDuckDBCAPI2Load(h C.duckdb_v2_extension_handle, context C.duckdb_v2_context_handle, slot *C.duckdb_v2_error_info_handle) {
	e := &Extension{h: h, context: context}
	defer func() {
		e.mu.Lock()
		e.h, e.context = nil, nil
		e.mu.Unlock()
		if panicValue := recover(); panicValue != nil {
			report(slot, fmt.Errorf("capi2: initialization panic: %v", panicValue))
		}
	}()
	if ExtensionMain == nil {
		report(slot, errors.New("capi2: no extension initializer"))
		return
	}
	report(slot, ExtensionMain(e))
}

//export goDuckDBCAPI2Scalar
func goDuckDBCAPI2Scalar(info C.duckdb_v2_scalar_function_exec_info_handle, _ C.duckdb_v2_context_handle, slot *C.duckdb_v2_error_info_handle) {
	defer func() {
		if panicValue := recover(); panicValue != nil {
			report(slot, fmt.Errorf("capi2: scalar panic: %v", panicValue))
		}
	}()
	var token C.uintptr_t
	var data *C.int64_t
	var count C.idx_t
	var owned C.duckdb_v2_error_info_handle
	code := C.capi2_scalar_output(info, &token, &data, &count, &owned)
	if err := check(code, &owned, "reading callback output"); err != nil {
		report(slot, err)
		return
	}
	fn := cgo.Handle(token).Value().(func() (int64, error))
	output := unsafe.Slice(data, int(count))
	for index := range output {
		value, err := fn()
		if err != nil {
			report(slot, err)
			return
		}
		output[index] = C.int64_t(value)
	}
}

//export goDuckDBCAPI2Delete
func goDuckDBCAPI2Delete(token C.uintptr_t) {
	// A native opaque owns each token exactly once. Contain even an invariant
	// violation at the C callback boundary rather than unwinding through C.
	defer func() {
		if panicValue := recover(); panicValue != nil {
			_, _ = fmt.Fprintf(os.Stderr, "capi2: cleanup panic: %v\n", panicValue)
		}
	}()
	cgo.Handle(token).Delete()
}
