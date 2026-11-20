package duckdb

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

// HugeInt is a signed 128-bit integer with value Upper * 2^64 + Lower.
// It binds as HUGEINT and appends to HUGEINT, UHUGEINT, BIGNUM, and JSON
// columns, with range checks when appending across signedness. DECIMAL
// appends reject non-nil values. Query results remain *big.Int; use
// GetVectorView and GetVectorWriter for typed vector access.
type HugeInt struct {
	Lower uint64
	Upper int64
}

func (value HugeInt) bigInt() *big.Int {
	hi := mapping.NewHugeInt(value.Lower, value.Upper)
	return hugeIntToNative(&hi)
}

// MarshalJSON encodes the value as a JSON integer.
func (value HugeInt) MarshalJSON() ([]byte, error) {
	return value.bigInt().MarshalJSON()
}

// UnmarshalJSON decodes a JSON integer in the signed 128-bit range.
// A JSON null leaves the value unchanged.
func (value *HugeInt) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return nil
	}
	var integer big.Int
	if err := json.Unmarshal(data, &integer); err != nil {
		return err
	}
	hi, err := hugeIntFromNative(&integer)
	if err != nil {
		return fmt.Errorf("value %s out of range for HugeInt", integer.String())
	}
	value.Lower, value.Upper = mapping.HugeIntMembers(&hi)
	return nil
}

// UHugeInt is an unsigned 128-bit integer with value Upper * 2^64 + Lower.
// It binds as UHUGEINT and appends to HUGEINT, UHUGEINT, BIGNUM, and JSON
// columns, with range checks when appending across signedness. DECIMAL
// appends reject non-nil values. Query results remain *big.Int; use
// GetVectorView and GetVectorWriter for typed vector access.
type UHugeInt struct {
	Lower uint64
	Upper uint64
}

func (value UHugeInt) bigInt() *big.Int {
	uhi := mapping.NewUHugeInt(value.Lower, value.Upper)
	return uhugeIntToNative(&uhi)
}

// MarshalJSON encodes the value as a JSON integer.
func (value UHugeInt) MarshalJSON() ([]byte, error) {
	return value.bigInt().MarshalJSON()
}

// UnmarshalJSON decodes a JSON integer in the unsigned 128-bit range.
// A JSON null leaves the value unchanged.
func (value *UHugeInt) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return nil
	}
	var integer big.Int
	if err := json.Unmarshal(data, &integer); err != nil {
		return err
	}
	uhi, err := uhugeIntFromNative(&integer)
	if err != nil {
		return fmt.Errorf("value %s out of range for UHugeInt", integer.String())
	}
	value.Lower, value.Upper = mapping.UHugeIntMembers(&uhi)
	return nil
}
