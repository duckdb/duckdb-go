package capi2

/*
#include "shims.h"
*/
import "C"

import (
	"errors"
	"fmt"
)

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
	return check(code, info, "interrupting connection")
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
	if err = check(code, info, "reading result schema"); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, check(C.capi2_schema_destroy(&schema), nil, "destroying schema")) }()
	var count C.idx_t
	info = nil
	code = C.capi2_schema_count(schema, &count, &info)
	if err = check(code, info, "reading column count"); err != nil {
		return nil, err
	}
	for index := C.idx_t(0); index < count; index++ {
		var name C.duckdb_v2_identifier_t
		info = nil
		code = C.capi2_schema_field(schema, index, &name, &info)
		if err = check(code, info, "reading column name"); err != nil {
			return nil, err
		}
		columns = append(columns, C.GoStringN(name.ptr, C.int(name.len)))
	}
	return columns, nil
}

// Value is a correctness bridge for the experiment: BIGINT, VARCHAR and NULL.
// Other SQL types must be cast explicitly until their conversions are ported.
//
//nolint:nonamedreturns // Include owned-value cleanup failures.
func (c *Chunk) Value(column, row uint64) (out any, err error) {
	if c == nil || c.h == nil {
		return nil, errClosed
	}
	var vector C.duckdb_v2_vector_handle
	var info C.duckdb_v2_error_info_handle
	code := C.capi2_chunk_vector(c.h, C.idx_t(column), &vector, &info)
	if err = check(code, info, "reading vector"); err != nil {
		return nil, err
	}
	var value C.duckdb_v2_value_handle
	info = nil
	code = C.capi2_vector_value(vector, C.idx_t(row), &value, &info)
	if err = check(code, info, "reading value"); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, check(C.capi2_value_destroy(&value), nil, "destroying value")) }()
	var isNull C.bool
	info = nil
	code = C.capi2_value_null(value, &isNull, &info)
	if err = check(code, info, "checking NULL"); err != nil || bool(isNull) {
		return nil, err
	}
	var id C.DUCKDB_V2_LOGICAL_TYPE_ID
	info = nil
	code = C.capi2_value_id(value, &id, &info)
	if err = check(code, info, "reading value type"); err != nil {
		return nil, err
	}
	info = nil
	switch id {
	case C.DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT:
		var number C.int64_t
		code = C.capi2_value_bigint(value, &number, &info)
		if err = check(code, info, "reading BIGINT"); err != nil {
			return nil, err
		}
		return int64(number), nil
	case C.DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR:
		var text C.duckdb_v2_str
		code = C.capi2_value_text(value, &text, &info)
		if err = check(code, info, "reading VARCHAR"); err != nil {
			return nil, err
		}
		return C.GoStringN(text.ptr, C.int(text.len)), nil
	default:
		return nil, fmt.Errorf("capi2: unsupported result type %d; cast to BIGINT or VARCHAR", id)
	}
}
