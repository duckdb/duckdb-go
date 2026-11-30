// Package capi2 wraps the pinned experimental C API v2. NewEnvironment gates
// embedded native access. Extension access is scoped to installed host callbacks.
// Handles must not be copied or closed concurrently with their operations.
// Close owned handles in dependency order. V1 handles are unrelated.
package capi2

/*
#cgo CPPFLAGS: -DDUCKDB_V2_API_ALLOW_UNSTABLE=1
#include <stdlib.h>
#include "shims.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
	"unsafe"

	_ "github.com/duckdb/duckdb-go/v2/internal/capi2/include"
)

type Code uint32

var errClosed = errors.New("capi2: nil or closed handle")

const (
	ResourceInUse       Code = C.DUCKDB_V2_ERROR_RESOURCE_IN_USE
	IOGeneral           Code = C.DUCKDB_V2_ERROR_IO_GENERAL
	MetadataDeferred    Code = C.DUCKDB_V2_ERROR_INPUT_METADATA_DEFERRED
	DatabaseTransaction Code = C.DUCKDB_V2_ERROR_DATABASE_TRANSACTION
)

// Error copies the native message before releasing the caller-owned error slot.
type Error struct {
	Code    Code
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("capi2: %s (%d)", e.Message, e.Code) }

// check converts a native status. It copies and destroys any caller-owned
// error info, leaving the slot empty for the next call.
func check(code C.DUCKDB_V2_ERROR, info *C.duckdb_v2_error_info_handle, operation string) error {
	var err error
	if code != C.DUCKDB_V2_ERROR_NONE {
		native := &Error{Code: Code(code), Message: operation}
		if info != nil && *info != nil {
			var text C.duckdb_v2_str
			if status := C.capi2_error_text(*info, &text); status != C.DUCKDB_V2_ERROR_NONE {
				err = &Error{Code: Code(status), Message: "reading error text"}
			} else {
				native.Message = C.GoStringN(text.ptr, C.int(text.len))
			}
		}
		err = errors.Join(native, err)
	}
	if info != nil && *info != nil {
		if status := C.capi2_error_destroy(info); status != C.DUCKDB_V2_ERROR_NONE {
			err = errors.Join(err, &Error{Code: Code(status), Message: "destroying error info"})
		}
	}
	return err
}

// cString copies text for C. Free the result with C.free.
func cString(s, what string) (*C.char, error) {
	if !utf8.ValidString(s) || strings.IndexByte(s, 0) >= 0 {
		return nil, fmt.Errorf("capi2: %s must be valid UTF-8 without NUL", what)
	}
	return C.CString(s), nil
}

type (
	Environment struct {
		h C.duckdb_v2_environment_handle
	}
	Instance   struct{ h C.duckdb_v2_instance_handle }
	Connection struct{ h C.duckdb_v2_connection_handle }
	Statements struct {
		h C.duckdb_v2_statement_iterator_handle
	}
	Statement struct {
		h C.duckdb_v2_sql_statement_handle
	}
	Result struct{ h C.duckdb_v2_result_handle }
	Chunk  struct{ h C.duckdb_v2_data_chunk_handle }
)

func NewEnvironment() (*Environment, error) {
	if err := initializeEnvironment(); err != nil {
		return nil, err
	}
	env := &Environment{}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_environment_create(&env.h, &info)
	if err := check(code, &info, "creating environment"); err != nil {
		return nil, err
	}
	return env, nil
}

func (e *Environment) Close() error {
	if e == nil || e.h == nil {
		return nil
	}
	return check(C.capi2_environment_destroy(&e.h), nil, "destroying environment")
}

// NewInstance starts with extension autoload and autoinstall disabled.
// Embedded bootstrap supplies statically linked extensions, not a local cache.
func (e *Environment) NewInstance() (*Instance, error) {
	if e == nil || e.h == nil {
		return nil, errClosed
	}
	instance := &Instance{}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_instance_create(e.h, &instance.h, &info)
	if err := check(code, &info, "creating instance"); err != nil {
		return nil, err
	}
	return instance, nil
}

// Attach makes the database the default for subsequently created connections.
func (i *Instance) Attach(path string) error {
	if i == nil || i.h == nil {
		return errClosed
	}
	data, err := cString(path, "database path")
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(data))
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_instance_attach(i.h, data, C.idx_t(len(path)), &info)
	return check(code, &info, "attaching database")
}

func (i *Instance) Close() error {
	if i == nil || i.h == nil {
		return nil
	}
	return check(C.capi2_instance_destroy(&i.h), nil, "destroying instance")
}

func (i *Instance) Connect() (*Connection, error) {
	if i == nil || i.h == nil {
		return nil, errClosed
	}
	conn := &Connection{}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_connection_create(i.h, &conn.h, &info)
	if err := check(code, &info, "creating connection"); err != nil {
		return nil, err
	}
	return conn, nil
}

func (c *Connection) Close() error {
	if c == nil || c.h == nil {
		return nil
	}
	return check(C.capi2_connection_destroy(&c.h), nil, "destroying connection")
}

func (c *Connection) Parse(sql string) (*Statements, error) {
	if c == nil || c.h == nil {
		return nil, errClosed
	}
	data, err := cString(sql, "SQL")
	if err != nil {
		return nil, err
	}
	defer C.free(unsafe.Pointer(data))
	iterator := &Statements{}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_parse(c.h, data, &iterator.h, &info)
	if err := check(code, &info, "parsing SQL"); err != nil {
		return nil, err
	}
	return iterator, nil
}

// Execute borrows the statement. Execution can fail later during Drain or Fetch.
func (c *Connection) Execute(statement *Statement) (*Result, error) {
	if c == nil || c.h == nil || statement == nil || statement.h == nil {
		return nil, errClosed
	}
	result := &Result{}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_execute(c.h, statement.h, &result.h, &info)
	if err := check(code, &info, "executing statement"); err != nil {
		return nil, err
	}
	return result, nil
}

// Query executes exactly one SQL statement and releases the parser and statement.
//
//nolint:nonamedreturns // Native cleanup failures must be included in the returned error.
func (c *Connection) Query(sql string) (result *Result, err error) {
	defer func() {
		if err != nil {
			err = errors.Join(err, result.Close())
			result = nil
		}
	}()
	iterator, err := c.Parse(sql)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, iterator.Close()) }()
	statement, err := iterator.Next()
	if err != nil {
		return nil, err
	}
	if statement == nil {
		return nil, errors.New("capi2: expected one SQL statement")
	}
	defer func() { err = errors.Join(err, statement.Close()) }()
	extra, err := iterator.Next()
	if err != nil {
		return nil, err
	}
	if extra != nil {
		return nil, errors.Join(errors.New("capi2: expected one SQL statement"), extra.Close())
	}
	return c.Execute(statement)
}

// Interrupt may run concurrently with execution, but not with Connection.Close.
func (c *Connection) Interrupt() error {
	if c == nil || c.h == nil {
		return errClosed
	}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_interrupt(c.h, &info)
	return check(code, &info, "interrupting connection")
}

// Next returns nil at end of input. Each statement is independently owned.
func (s *Statements) Next() (*Statement, error) {
	if s == nil || s.h == nil {
		return nil, errClosed
	}
	statement := &Statement{}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_iterator_next(s.h, &statement.h, &info)
	if err := check(code, &info, "reading next statement"); err != nil {
		return nil, err
	}
	if statement.h == nil {
		return nil, nil
	}
	return statement, nil
}

func (s *Statements) Close() error {
	if s == nil || s.h == nil {
		return nil
	}
	return check(C.capi2_iterator_destroy(&s.h), nil, "destroying statement iterator")
}

func (s *Statement) Close() error {
	if s == nil || s.h == nil {
		return nil
	}
	return check(C.capi2_statement_destroy(&s.h), nil, "destroying statement")
}

// Close aborts unfinished execution. Call Drain to complete side effects first.
func (r *Result) Close() error {
	if r == nil || r.h == nil {
		return nil
	}
	return check(C.capi2_result_destroy(&r.h), nil, "destroying result")
}

func (r *Result) Drain() (uint64, error) {
	if r == nil || r.h == nil {
		return 0, errClosed
	}
	var changed C.idx_t
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_drain(r.h, &changed, &info)
	if err := check(code, &info, "draining result"); err != nil {
		return 0, err // changed is unspecified on failure
	}
	return uint64(changed), nil
}

// Fetch returns an owned chunk, or nil at end of stream.
func (r *Result) Fetch() (*Chunk, error) {
	if r == nil || r.h == nil {
		return nil, errClosed
	}
	chunk := &Chunk{}
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_fetch(r.h, &chunk.h, &info)
	if err := check(code, &info, "fetching chunk"); err != nil {
		return nil, err
	}
	if chunk.h == nil {
		return nil, nil
	}
	return chunk, nil
}

// Columns copies schema names before releasing the owned schema and its borrowed fields.
//
//nolint:nonamedreturns // Include owned-schema cleanup failures.
func (r *Result) Columns() (columns []string, err error) {
	if r == nil || r.h == nil {
		return nil, errClosed
	}
	var schema C.duckdb_v2_schema_handle
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_schema(r.h, &schema, &info)
	if err = check(code, &info, "reading result schema"); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, check(C.capi2_schema_destroy(&schema), nil, "destroying schema")) }()
	var count C.idx_t
	code = C.capi2_schema_count(schema, &count, &info)
	if err = check(code, &info, "reading column count"); err != nil {
		return nil, err
	}
	for index := C.idx_t(0); index < count; index++ {
		var name C.duckdb_v2_identifier_t
		code = C.capi2_schema_field(schema, index, &name, &info)
		if err = check(code, &info, "reading column name"); err != nil {
			return nil, err
		}
		columns = append(columns, C.GoStringN(name.ptr, C.int(name.len)))
	}
	return columns, nil
}

func (c *Chunk) Close() error {
	if c == nil || c.h == nil {
		return nil
	}
	return check(C.capi2_chunk_destroy(&c.h), nil, "destroying chunk")
}

func (c *Chunk) Size() (uint64, error) {
	if c == nil || c.h == nil {
		return 0, errClosed
	}
	var size C.idx_t
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_chunk_size(c.h, &size, &info)
	if err := check(code, &info, "reading chunk size"); err != nil {
		return 0, err
	}
	return uint64(size), nil
}

// Value is a correctness bridge for the experiment: BIGINT, VARCHAR and NULL.
// Other SQL types must be cast explicitly until their conversions are ported.
//
//nolint:nonamedreturns // Include owned-value cleanup failures.
func (c *Chunk) Value(column, row uint64) (out any, err error) {
	if c == nil || c.h == nil {
		return nil, errClosed
	}
	var vector C.duckdb_v2_vector_handle // borrowed from the chunk
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_chunk_vector(c.h, C.idx_t(column), &vector, &info)
	if err = check(code, &info, "reading vector"); err != nil {
		return nil, err
	}
	var value C.duckdb_v2_value_handle
	code = C.capi2_vector_value(vector, C.idx_t(row), &value, &info)
	if err = check(code, &info, "reading value"); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, check(C.capi2_value_destroy(&value), nil, "destroying value")) }()
	var isNull C.bool
	code = C.capi2_value_null(value, &isNull, &info)
	if err = check(code, &info, "checking NULL"); err != nil || bool(isNull) {
		return nil, err
	}
	var id C.DUCKDB_V2_LOGICAL_TYPE_ID
	code = C.capi2_value_id(value, &id, &info)
	if err = check(code, &info, "reading value type"); err != nil {
		return nil, err
	}
	switch id {
	case C.DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT:
		var number C.int64_t
		code = C.capi2_value_bigint(value, &number, &info)
		if err = check(code, &info, "reading BIGINT"); err != nil {
			return nil, err
		}
		return int64(number), nil
	case C.DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR:
		var text C.duckdb_v2_str
		code = C.capi2_value_text(value, &text, &info)
		if err = check(code, &info, "reading VARCHAR"); err != nil {
			return nil, err
		}
		return C.GoStringN(text.ptr, C.int(text.len)), nil
	default:
		return nil, fmt.Errorf("capi2: unsupported result type %d; cast to BIGINT or VARCHAR", id)
	}
}
