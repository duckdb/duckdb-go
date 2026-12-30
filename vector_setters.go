package duckdb

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

// isNullInput reports whether val is a NULL write. An untyped nil or a nil
// pointer to time.Time, big.Int, HugeInt, UHugeInt, Interval, Bit, or UUID writes
// NULL regardless of the target column. Unlike isNil, this check is allocation-free
// and does not treat nil maps or slices as NULL: a nil []any is an empty LIST.
func isNullInput[S any](val S) bool {
	switch v := any(val).(type) {
	case nil:
		return true
	case *time.Time:
		return v == nil
	case *big.Int:
		return v == nil
	case *HugeInt:
		return v == nil
	case *UHugeInt:
		return v == nil
	case *Interval:
		return v == nil
	case *Bit:
		return v == nil
	case *UUID:
		return v == nil
	}
	return false
}

// clearRowNulls marks the row valid, including the STRUCT, UNION, and ARRAY
// children that store their values in the row's slots. Non-NULL writes do not
// set validity, so a row slot that is written again must be cleared first.
func (vec *vector) clearRowNulls(rowIdx mapping.IdxT) {
	vec.clearNull(rowIdx)
	switch vec.Type {
	case TYPE_STRUCT, TYPE_UNION:
		for i := range vec.childVectors {
			vec.childVectors[i].clearRowNulls(rowIdx)
		}
	case TYPE_ARRAY:
		for i := range vec.arrayLength {
			vec.childVectors[0].clearRowNulls(rowIdx*vec.arrayLength + i)
		}
	}
}

func (vec *vector) setNull(rowIdx mapping.IdxT) {
	mapping.ValiditySetRowInvalid(vec.maskPtr, rowIdx)
	if vec.Type == TYPE_STRUCT || vec.Type == TYPE_UNION {
		for i := range vec.childVectors {
			vec.childVectors[i].setNull(rowIdx)
		}
	}
}

// clearNull marks the row valid if an earlier write left it NULL.
func (vec *vector) clearNull(rowIdx mapping.IdxT) {
	if vec.getNull(rowIdx) {
		mapping.ValiditySetRowValid(vec.maskPtr, rowIdx)
	}
}

func setPrimitive[T any](vec *vector, rowIdx mapping.IdxT, v T) {
	elementSize := unsafe.Sizeof(v)
	offset := uintptr(rowIdx) * elementSize
	ptr := unsafe.Add(vec.dataPtr, offset)
	*(*T)(ptr) = v
}

func setNumeric[S any, T numericType](vec *vector, rowIdx mapping.IdxT, val S) error {
	var fv T
	switch v := any(val).(type) {
	case uint8:
		fv = T(v)
	case int8:
		fv = T(v)
	case uint16:
		fv = T(v)
	case int16:
		fv = T(v)
	case uint32:
		fv = T(v)
	case int32:
		fv = T(v)
	case uint64:
		fv = T(v)
	case int64:
		fv = T(v)
	case uint:
		fv = T(v)
	case int:
		fv = T(v)
	case float32:
		fv = T(v)
	case float64:
		fv = T(v)
	case Decimal:
		if v.Value == nil {
			return castError(reflect.TypeOf(val).String(), reflect.TypeOf(fv).String())
		}
		if v.Value.IsUint64() {
			fv = T(v.Value.Uint64())
		} else {
			fv = T(v.Value.Int64())
		}
	default:
		return castError(reflect.TypeOf(val).String(), reflect.TypeOf(fv).String())
	}
	setPrimitive(vec, rowIdx, fv)
	return nil
}

func setBool[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	var b bool
	switch v := any(val).(type) {
	case bool:
		b = v
	default:
		return castError(reflect.TypeOf(val).String(), reflectTypeBool.String())
	}
	setPrimitive(vec, rowIdx, b)
	return nil
}

func setTS[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	switch vec.Type {
	case TYPE_TIMESTAMP, TYPE_TIMESTAMP_TZ:
		ts, err := inferTimestamp(vec.Type, val)
		if err != nil {
			return err
		}
		setPrimitive(vec, rowIdx, ts)
	case TYPE_TIMESTAMP_S:
		ts, err := inferTimestampS(val)
		if err != nil {
			return err
		}
		setPrimitive(vec, rowIdx, ts)
	case TYPE_TIMESTAMP_MS:
		ts, err := inferTimestampMS(val)
		if err != nil {
			return err
		}
		setPrimitive(vec, rowIdx, ts)
	case TYPE_TIMESTAMP_NS, TYPE_TIMESTAMP_TZ_NS:
		ts, err := inferTimestampNS(val)
		if err != nil {
			return err
		}
		setPrimitive(vec, rowIdx, ts)
	default:
		return castError(reflect.TypeOf(val).String(), "")
	}
	return nil
}

func setDate[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	date, err := inferDate(val)
	if err != nil {
		return err
	}
	setPrimitive(vec, rowIdx, date)
	return nil
}

func setTime[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	switch vec.Type {
	case TYPE_TIME:
		ti, err := inferTime(val)
		if err != nil {
			return err
		}
		setPrimitive(vec, rowIdx, ti)
	case TYPE_TIME_TZ:
		ti, err := inferTimeTZ(val)
		if err != nil {
			return err
		}
		setPrimitive(vec, rowIdx, ti)
	}
	return nil
}

func setInterval[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	i, err := inferInterval(val)
	if err != nil {
		return err
	}
	setPrimitive(vec, rowIdx, i)
	return nil
}

func setHugeint[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	hi, err := inferHugeInt(val)
	if err != nil {
		return err
	}
	setPrimitive(vec, rowIdx, hi)
	return nil
}

func setUhugeint[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	uhi, err := inferUHugeInt(val)
	if err != nil {
		return err
	}
	setPrimitive(vec, rowIdx, uhi)
	return nil
}

func setBignum[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	i, err := numToBigInt(val)
	if err != nil {
		return err
	}

	// DuckDB BIGNUM format:
	// - 3-byte header: (length | 0x800000), complemented for negative
	// - Big-endian magnitude, complemented for negative
	isNegative := i.Sign() < 0
	absVal := new(big.Int).Abs(i)
	magnitude := absVal.Bytes()

	// Ensure at least 1 byte of magnitude (for zero)
	if len(magnitude) == 0 {
		magnitude = []byte{0}
	}

	// Build header: length | 0x800000
	length := uint32(len(magnitude))
	header := length | 0x00800000
	if isNegative {
		header = ^header
	}

	// Build output: 3 header bytes + magnitude
	data := make([]byte, 3+len(magnitude))
	data[0] = byte(header >> 16)
	data[1] = byte(header >> 8)
	data[2] = byte(header)

	if isNegative {
		// Complement magnitude bytes
		for j, b := range magnitude {
			data[3+j] = ^b
		}
	} else {
		copy(data[3:], magnitude)
	}

	mapping.VectorAssignStringElementLen(vec.vec, rowIdx, data)
	return nil
}

func setBytes[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	var b []byte
	switch v := any(val).(type) {
	case string:
		// Borrow the string's bytes; converting it to []byte would copy it.
		b = unsafe.Slice(unsafe.StringData(v), len(v))
	case []byte:
		b = v
	default:
		return castError(reflect.TypeOf(val).String(), reflect.String.String())
	}
	// DuckDB copies the bytes without validating them, so check VARCHAR
	// (including JSON) here. BLOB and GEOMETRY hold arbitrary bytes.
	if vec.Type == TYPE_VARCHAR && !validUTF8(b) {
		return errInvalidUTF8
	}
	mapping.UnsafeVectorAssignStringElementLen(vec.vec, rowIdx, b)
	return nil
}

// utf8CgoCheckLength is the length from which validUTF8 uses DuckDB's check.
// On amd64 it beats utf8.Valid on non-ASCII text from about this length
// despite its cgo call; on arm64 it is somewhat slower. 256 keeps the worst
// case small on both. Revisit when the minimum Go version rises, since newer
// Go narrows the gap.
const utf8CgoCheckLength = 256

// validUTF8 reports whether b is valid UTF-8. utf8.Valid and DuckDB's check
// accept the same inputs.
func validUTF8(b []byte) bool {
	if len(b) < utf8CgoCheckLength {
		return utf8.Valid(b)
	}
	errData := mapping.ValidUtf8Check(b)
	if errData.Ptr == nil {
		return true
	}
	mapping.DestroyErrorData(&errData)
	return false
}

func setBit[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	var bit Bit
	switch v := any(val).(type) {
	case Bit:
		bit = v
	case *Bit:
		bit = *v
	case string:
		var err error
		bit, err = NewBitFromString(v)
		if err != nil {
			return err
		}
	case []byte:
		var err error
		bit, err = NewBitFromString(string(v))
		if err != nil {
			return err
		}
	default:
		return castError(reflect.TypeOf(val).String(), reflectTypeBit.String())
	}
	if err := bit.Validate(); err != nil {
		return err
	}
	mapping.VectorAssignStringElementLen(vec.vec, rowIdx, bit.Data)
	return nil
}

func setJSON[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	bytes, err := json.Marshal(val)
	if err != nil {
		return err
	}
	return setBytes(vec, rowIdx, bytes)
}

func setDecimal[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	// Native 128-bit integer inputs need scaling and width validation before
	// they can be written to DECIMAL columns.
	switch any(val).(type) {
	case HugeInt, *HugeInt, UHugeInt, *UHugeInt:
		return castErrorForValue(val, "DECIMAL")
	}

	if d, ok := any(val).(Decimal); ok {
		converted, err := d.forColumn(vec.decimalWidth, vec.decimalScale)
		if err != nil {
			return err
		}
		return setDecimalCoefficient(vec, rowIdx, converted)
	}
	// Raw numbers are already coefficients. Check the declared precision
	// before converting to the (potentially wider) physical integer.
	if !fitsDecimalWidth(val, vec.decimalWidth) {
		return errDecimalValueExceedsWidth
	}
	return setDecimalCoefficient(vec, rowIdx, val)
}

func fitsDecimalWidth(val any, width uint8) bool {
	limit := &decimalPowers[width]
	v := reflect.ValueOf(val)
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return !limit.IsInt64() || (v.Int() > -limit.Int64() && v.Int() < limit.Int64())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return !limit.IsUint64() || v.Uint() < limit.Uint64()
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return false
		}
		// Match the setter's truncation without rounding the width limit.
		coefficient, _ := new(big.Float).SetFloat64(f).Int(nil)
		return coefficient.CmpAbs(limit) < 0
	}
	if n, ok := val.(*big.Int); ok {
		return n.CmpAbs(limit) < 0
	}
	// Let the setter report unsupported types.
	return true
}

func setDecimalCoefficient[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	switch vec.internalType {
	case TYPE_SMALLINT:
		return setNumeric[S, int16](vec, rowIdx, val)
	case TYPE_INTEGER:
		return setNumeric[S, int32](vec, rowIdx, val)
	case TYPE_BIGINT:
		return setNumeric[S, int64](vec, rowIdx, val)
	case TYPE_HUGEINT:
		return setHugeint(vec, rowIdx, val)
	default:
		return unsupportedTypeError(typeName(vec.internalType))
	}
}

func setEnum[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	var str string
	switch v := any(val).(type) {
	case string:
		str = v
	default:
		return castError(reflect.TypeOf(val).String(), reflectTypeString.String())
	}

	if v, ok := vec.namesDict[str]; ok {
		switch vec.internalType {
		case TYPE_UTINYINT:
			return setNumeric[uint32, uint8](vec, rowIdx, v)
		case TYPE_USMALLINT:
			return setNumeric[uint32, uint16](vec, rowIdx, v)
		case TYPE_UINTEGER:
			return setNumeric[uint32, uint32](vec, rowIdx, v)
		case TYPE_UBIGINT:
			return setNumeric[uint32, uint64](vec, rowIdx, v)
		default:
			return unsupportedTypeError(typeName(vec.internalType))
		}
	}
	return invalidInputError(str, "value in enum dictionary")
}

func setList[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	list, err := extractSlice(val)
	if err != nil {
		return err
	}

	// Set the offset and length of the list vector using the current size of the child vector.
	childVectorSize := mapping.ListVectorGetSize(vec.vec)
	listEntry := mapping.NewListEntry(uint64(childVectorSize), uint64(len(list)))
	setPrimitive(vec, rowIdx, listEntry)

	newLength := mapping.IdxT(len(list)) + childVectorSize
	vec.resizeListVector(newLength)
	return setSliceChildren(vec, list, childVectorSize)
}

func setStruct[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	var m map[string]any
	switch v := any(val).(type) {
	case map[string]any:
		m = v
	default:
		// FIXME: Add support for all map types.

		// Catch mismatching types.
		goType := reflect.TypeOf(val)
		if goType.Kind() != reflect.Struct {
			return castError(goType.String(), reflect.Struct.String())
		}

		m = make(map[string]any)
		rv := reflect.ValueOf(val)
		structType := rv.Type()

		for i := range structType.NumField() {
			if !rv.Field(i).CanInterface() {
				continue
			}
			fieldName := structType.Field(i).Name
			if name, ok := structType.Field(i).Tag.Lookup("db"); ok {
				fieldName = name
			}
			if _, ok := m[fieldName]; ok {
				return duplicateNameError(fieldName)
			}
			m[fieldName] = rv.Field(i).Interface()
		}
	}

	for i := range vec.childVectors {
		child := &vec.childVectors[i]
		name := vec.structEntries[i].Name()
		v, ok := m[name]
		if !ok {
			return structFieldError("missing field", name)
		}
		err := setVectorVal(child, rowIdx, v)
		if err != nil {
			return err
		}
	}
	return nil
}

func setMap[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	var m OrderedMap

	switch v := any(val).(type) {
	case OrderedMap:
		m = v
	case Map:
		m = orderedMapFromMap(v)
	default:
		return castError(reflect.TypeOf(val).String(), reflectTypeMap.String())
	}

	// Reserve the MAP's LIST storage, then write its key/value children directly.
	childVectorSize := mapping.ListVectorGetSize(vec.vec)
	listEntry := mapping.NewListEntry(uint64(childVectorSize), uint64(m.Len()))
	setPrimitive(vec, rowIdx, listEntry)
	vec.resizeListVector(childVectorSize + mapping.IdxT(m.Len()))

	children := vec.childVectors[0].childVectors
	for i, key := range m.keys {
		idx := childVectorSize + mapping.IdxT(i)
		if err := setVectorVal(&children[0], idx, key); err != nil {
			return err
		}
		if err := setVectorVal(&children[1], idx, m.values[i]); err != nil {
			return err
		}
	}
	return nil
}

func setArray[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	array, err := extractSlice(val)
	if err != nil {
		return err
	}
	if len(array) != int(vec.arrayLength) {
		return invalidInputError(fmt.Sprintf("array of length %d", len(array)), fmt.Sprintf("array of length %d", vec.arrayLength))
	}
	return setSliceChildren(vec, array, rowIdx*vec.arrayLength)
}

func setSliceChildren(vec *vector, s []any, offset mapping.IdxT) error {
	childVector := &vec.childVectors[0]
	for i, entry := range s {
		rowIdx := mapping.IdxT(i) + offset
		err := setVectorVal(childVector, rowIdx, entry)
		if err != nil {
			return err
		}
	}
	return nil
}

func setUUID[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	id, err := inferUUID(val)
	if err != nil {
		return err
	}
	setPrimitive(vec, rowIdx, id)
	return nil
}

func setUnion[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	switch v := any(val).(type) {
	case Union:
		// Get the tag index.
		tag, found := vec.namesDict[v.Tag]
		if !found {
			return invalidInputError("tag", v.Tag)
		}

		// Set the tag in the tag vector.
		setPrimitive(&vec.childVectors[0], rowIdx, uint8(tag))

		// Set the value in the tagged member vector, and set all other members to NULL.
		for i := 1; i < len(vec.childVectors); i++ {
			child := &vec.childVectors[i]
			if uint32(i) == tag+1 {
				if err := setVectorVal(child, rowIdx, v.Value); err != nil {
					return err
				}
				continue
			}
			child.setNull(rowIdx)
		}

		return nil

	default:
		// Try each member until we find one accepting the value.
		match := 0
		for i := 1; i < len(vec.childVectors); i++ {
			childVec := &vec.childVectors[i]
			err := setVectorVal(childVec, rowIdx, val)
			if err == nil {
				// The member accepted the value.
				match = i
				// Set the tag.
				setPrimitive(&vec.childVectors[0], rowIdx, uint8(i-1))
				break
			}
		}
		if match != 0 {
			// Set all other members to NULL.
			for i := 1; i < len(vec.childVectors); i++ {
				if i != match {
					vec.childVectors[i].setNull(rowIdx)
				}
			}
			return nil
		}

		// No member accepted the value.
		return castError(reflect.TypeOf(val).String(), "UNION member")
	}
}

// setVectorVal writes val to the vector at rowIdx.
//
// This is the only write dispatch. DataChunk.SetValue reaches it with S = any,
// while SetChunkValue keeps the caller's concrete type, which lets the compiler
// instantiate the setter directly instead of boxing val through a callback.
//
//nolint:gocyclo
func setVectorVal[S any](vec *vector, rowIdx mapping.IdxT, val S) error {
	// A SQLNULL column has no writable storage. Reject every write, including
	// NULL, rather than silently accepting it.
	if vec.Type == TYPE_SQLNULL {
		return errSetSQLNULLValue
	}
	if isNullInput(val) {
		vec.setNull(rowIdx)
		return nil
	}

	switch vec.Type {
	case TYPE_BOOLEAN:
		return setBool(vec, rowIdx, val)
	case TYPE_TINYINT:
		return setNumeric[S, int8](vec, rowIdx, val)
	case TYPE_SMALLINT:
		return setNumeric[S, int16](vec, rowIdx, val)
	case TYPE_INTEGER:
		return setNumeric[S, int32](vec, rowIdx, val)
	case TYPE_BIGINT:
		return setNumeric[S, int64](vec, rowIdx, val)
	case TYPE_UTINYINT:
		return setNumeric[S, uint8](vec, rowIdx, val)
	case TYPE_USMALLINT:
		return setNumeric[S, uint16](vec, rowIdx, val)
	case TYPE_UINTEGER:
		return setNumeric[S, uint32](vec, rowIdx, val)
	case TYPE_UBIGINT:
		return setNumeric[S, uint64](vec, rowIdx, val)
	case TYPE_FLOAT:
		return setNumeric[S, float32](vec, rowIdx, val)
	case TYPE_DOUBLE:
		return setNumeric[S, float64](vec, rowIdx, val)
	case TYPE_DECIMAL:
		return setDecimal(vec, rowIdx, val)
	case TYPE_TIMESTAMP, TYPE_TIMESTAMP_S, TYPE_TIMESTAMP_MS, TYPE_TIMESTAMP_NS, TYPE_TIMESTAMP_TZ, TYPE_TIMESTAMP_TZ_NS:
		return setTS(vec, rowIdx, val)
	case TYPE_DATE:
		return setDate(vec, rowIdx, val)
	case TYPE_TIME, TYPE_TIME_TZ:
		return setTime(vec, rowIdx, val)
	case TYPE_INTERVAL:
		return setInterval(vec, rowIdx, val)
	case TYPE_HUGEINT:
		return setHugeint(vec, rowIdx, val)
	case TYPE_UHUGEINT:
		return setUhugeint(vec, rowIdx, val)
	case TYPE_BIGNUM:
		return setBignum(vec, rowIdx, val)
	case TYPE_VARCHAR:
		// DuckDB stores JSON as VARCHAR; only the alias tells them apart.
		if vec.isJSON {
			return setJSON(vec, rowIdx, val)
		}
		return setBytes(vec, rowIdx, val)
	case TYPE_BLOB, TYPE_GEOMETRY:
		return setBytes(vec, rowIdx, val)
	case TYPE_BIT:
		return setBit(vec, rowIdx, val)
	case TYPE_ENUM:
		return setEnum(vec, rowIdx, val)
	case TYPE_LIST:
		return setList(vec, rowIdx, val)
	case TYPE_STRUCT:
		return setStruct(vec, rowIdx, val)
	case TYPE_MAP:
		return setMap(vec, rowIdx, val)
	case TYPE_ARRAY:
		return setArray(vec, rowIdx, val)
	case TYPE_UUID:
		return setUUID(vec, rowIdx, val)
	case TYPE_UNION:
		return setUnion(vec, rowIdx, val)
	default:
		return unsupportedTypeError(unknownTypeErrMsg)
	}
}
