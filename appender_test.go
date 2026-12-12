package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/go-viper/mapstructure/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

type simpleStruct struct {
	A int32 `db:"a"`
	B string
}

type duplicateKeyStruct struct {
	A         int64 `db:"Duplicate"`
	Duplicate int64
}

type wrappedSimpleStruct struct {
	A string
	B simpleStruct
}

type wrappedStruct struct {
	N string
	M simpleStruct
}

type doubleWrappedStruct struct {
	X string
	Y wrappedStruct
}

type structWithList struct {
	L []int32
}

type mixedStruct struct {
	A struct {
		L []string
	}
	B []struct {
		L []int32
	}
	C struct {
		L OrderedMap
	}
}

type nestedDataRow struct {
	ID                  int64
	stringList          []string
	intList             []int32
	nestedIntList       [][]int32
	tripleNestedIntList [][][]int32
	simpleStruct        simpleStruct
	wrappedStruct       wrappedStruct
	doubleWrappedStruct doubleWrappedStruct
	structList          []simpleStruct
	structWithList      structWithList
	mix                 mixedStruct
	mixList             []mixedStruct
}

type resultRow struct {
	ID                  int64
	stringList          []any
	intList             []any
	nestedIntList       []any
	tripleNestedIntList []any
	simpleStruct        any
	wrappedStruct       any
	doubleWrappedStruct any
	structList          []any
	structWithList      any
	mix                 any
	mixList             []any
}

func castList[T any](val []any) []T {
	res := make([]T, len(val))
	for i, v := range val {
		res[i] = v.(T)
	}
	return res
}

func castMapListToStruct[T any](t *testing.T, val []any) []T {
	res := make([]T, len(val))
	for i, v := range val {
		err := mapstructure.Decode(v, &res[i])
		require.NoError(t, err)
	}
	return res
}

func castMapToStruct[T any](t *testing.T, val any) T {
	var res T
	err := mapstructure.Decode(val, &res)
	require.NoError(t, err)
	return res
}

func randInt(lo, hi int64) int64 {
	return rand.Int63n(hi-lo+1) + lo
}

const (
	appenderTypeDefault = "default"
	appenderTypeTable   = "table"
)

var appenderTypes = []string{appenderTypeDefault, appenderTypeTable}

func prepareAppender[T require.TestingT](t T, appenderType, createQuery string) (*Connector, *sql.DB, driver.Conn, *Appender) {
	c := newConnectorWrapper(t, ``, nil)

	// Create the table.
	db := sql.OpenDB(c)
	_, err := db.Exec(createQuery)
	require.NoError(t, err)

	conn := openDriverConnWrapper(t, c)

	if appenderType == "table" {
		appendQuery := `INSERT INTO test FROM appended_data`
		a := newTableAppenderWrapper(t, &conn, appendQuery, "", "", "test", []string{})
		return c, db, conn, a
	}

	a := newAppenderWrapper(t, &conn, "", "test")
	return c, db, conn, a
}

func prepareAppenderWithColumns[T require.TestingT](t T, query string, columns []string) (*Connector, *sql.DB, driver.Conn, *Appender) {
	c := newConnectorWrapper(t, ``, nil)

	db := sql.OpenDB(c)
	_, err := db.Exec(query)
	require.NoError(t, err)

	conn := openDriverConnWrapper(t, c)
	a, err := NewAppenderWithColumns(conn, "", "", "test", columns)
	require.NoError(t, err)
	return c, db, conn, a
}

func cleanupDb[T require.TestingT](t T, c *Connector, db *sql.DB, conn driver.Conn) {
	closeDriverConnWrapper(t, &conn)
	closeDbWrapper(t, db)
	closeConnectorWrapper(t, c)
}

func cleanupAppender[T require.TestingT](t T, c *Connector, db *sql.DB, conn driver.Conn, a *Appender) {
	closeAppenderWrapper(t, a)
	cleanupDb(t, c, db, conn)
}

func TestAppenderClose(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (i INTEGER)`)
	defer cleanupAppender(t, c, db, conn, a)
	require.NoError(t, a.AppendRow(int32(42)))
}

func TestAppenderClearAfterClose(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (i INTEGER)`)
	defer cleanupDb(t, c, db, conn)
	require.NoError(t, a.AppendRow(int32(42)))
	require.NoError(t, a.Close())
	require.ErrorContains(t, a.Clear(), "appender already closed")
}

func TestAppenderRejectsVariant(t *testing.T) {
	tests := []struct {
		name string
		open func(driver.Conn) (*Appender, error)
	}{
		{
			name: "all columns",
			open: func(conn driver.Conn) (*Appender, error) {
				return NewAppender(conn, "", "", "test")
			},
		},
		{
			name: "selected variant column",
			open: func(conn driver.Conn) (*Appender, error) {
				return NewAppenderWithColumns(conn, "", "", "test", []string{"variant_col"})
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := newConnectorWrapper(t, ``, nil)
			db := sql.OpenDB(c)
			_, err := db.Exec(`CREATE TABLE test (id INTEGER, variant_col VARIANT)`)
			require.NoError(t, err)

			conn := openDriverConnWrapper(t, c)
			defer cleanupDb(t, c, db, conn)

			a, err := tc.open(conn)
			defer closeAppenderWrapper(t, a)
			require.ErrorContains(t, err, "unsupported data type: VARIANT")
		})
	}
}

func TestQueryAppenderVariantShredding(t *testing.T) {
	// VARIANT shredding needs storage version >= v1.5.0 and an on-disk database:
	// CHECKPOINT rewrites row groups into shredded (typed) segments on disk.
	tempDir := t.TempDir()
	dbPath := tempDir + "/shred.db"

	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)
	db := sql.OpenDB(c)
	defer closeDbWrapper(t, db)

	// Ensure the bundled json extension is loaded instance-wide before any
	// appender INSERT casts through ::JSON.
	_, err := db.Exec(`SELECT '{}'::JSON`)
	require.NoError(t, err)

	_, err = db.Exec(fmt.Sprintf(`ATTACH '%s' AS shred (STORAGE_VERSION 'v1.5.0')`, dbPath))
	require.NoError(t, err)
	_, err = db.Exec(`CREATE TABLE shred.tbl_off (id INTEGER, col VARIANT)`)
	require.NoError(t, err)
	_, err = db.Exec(`CREATE TABLE shred.tbl_on (id INTEGER, col VARIANT)`)
	require.NoError(t, err)

	// Query-appender temp-table column types: INTEGER id + VARCHAR JSON document.
	// The INSERT casts the JSON text to a VARIANT object.
	intInfo, err := NewTypeInfo(TYPE_INTEGER)
	require.NoError(t, err)
	varcharInfo, err := NewTypeInfo(TYPE_VARCHAR)
	require.NoError(t, err)
	colTypes := []TypeInfo{intInfo, varcharInfo}

	const rowCount = 2048
	// Keys come from runtime data, not a compile-time Go struct: this is the
	// "keys not known ahead of time" requirement. json.Marshal serializes the map.
	fieldKeys := []string{"x", "y"}

	appendRows := func(table string) {
		conn := openDriverConnWrapper(t, c)
		defer closeDriverConnWrapper(t, &conn)
		query := fmt.Sprintf(
			`INSERT INTO shred.%s SELECT col1, col2::JSON::VARIANT FROM appended_data`, table)
		a := newQueryAppenderWrapper(t, &conn, query, "", colTypes, []string{})
		for i := range rowCount {
			obj := map[string]any{fieldKeys[0]: i, fieldKeys[1]: i * 100}
			payload, mErr := json.Marshal(obj)
			require.NoError(t, mErr)
			require.NoError(t, a.AppendRow(int32(i), string(payload)))
		}
		closeAppenderWrapper(t, a) // Close flushes -> runs the INSERT query
	}

	// Baseline: shredding disabled; checkpoint persists tbl_off unshredded.
	_, err = db.Exec(`SET variant_minimum_shredding_size = -1`)
	require.NoError(t, err)
	appendRows("tbl_off")
	_, err = db.Exec(`CHECKPOINT shred`)
	require.NoError(t, err)

	// Forced shredding; checkpoint rewrites tbl_on into typed value segments.
	_, err = db.Exec(`SET variant_minimum_shredding_size = 0`)
	require.NoError(t, err)
	appendRows("tbl_on")
	_, err = db.Exec(`CHECKPOINT shred`)
	require.NoError(t, err)

	// Shredded object fields surface as typed value segments in storage. The
	// untyped variant layout only uses UINTEGER/UTINYINT metadata (excluded here),
	// so a nonzero count of these types is direct proof of shredding.
	valueSegs := func(table string) int {
		var n int
		q := fmt.Sprintf(`SELECT count(*) FROM pragma_storage_info('shred.%s')
			WHERE column_name = 'col'
			  AND segment_type IN ('TINYINT','SMALLINT','INTEGER','BIGINT','HUGEINT',
			                       'USMALLINT','UBIGINT','UHUGEINT','FLOAT','DOUBLE')`, table)
		require.NoError(t, db.QueryRow(q).Scan(&n))
		return n
	}
	require.Equal(t, 0, valueSegs("tbl_off"), "unshredded variant must have no typed value segments")
	require.Positive(t, valueSegs("tbl_on"), "shredded variant must expose typed value segments")

	// Round-trip: the object is field-addressable by its dynamic keys.
	var vtype string
	require.NoError(t, db.QueryRow(
		`SELECT variant_typeof(col) FROM shred.tbl_on WHERE id = 5`).Scan(&vtype))
	require.Equal(t, "OBJECT(x, y)", vtype)

	var x, y int
	require.NoError(t, db.QueryRow(
		`SELECT (col.x)::INTEGER, (col.y)::INTEGER FROM shred.tbl_on WHERE id = 5`).Scan(&x, &y))
	require.Equal(t, 5, x)
	require.Equal(t, 500, y)
}

// jsonWriteTests lists how values written to a JSON column are stored.
// The values are marshaled with encoding/json, see SetChunkValue.
var jsonWriteTests = []struct {
	name  string
	value any
	// want is the stored value cast to VARCHAR.
	want any
}{
	{name: "string is a JSON string", value: `{"a":1}`, want: `"{\"a\":1}"`},
	{name: "raw message is a JSON document", value: json.RawMessage(`{"a":1}`), want: `{"a":1}`},
	{name: "map is a JSON object", value: map[string]any{"a": 1}, want: `{"a":1}`},
	{name: "byte slice is a base64 JSON string", value: []byte(`{"a":1}`), want: `"eyJhIjoxfQ=="`},
	{name: "HugeInt is a JSON integer", value: HugeInt{Lower: 5}, want: `5`},
	{name: "HugeInt pointer is a JSON integer", value: &HugeInt{Lower: 5, Upper: -2}, want: `-36893488147419103227`},
	{name: "UHugeInt is a JSON integer", value: UHugeInt{Lower: 1, Upper: 1 << 63}, want: `170141183460469231731687303715884105729`},
	{name: "UHugeInt pointer is a JSON integer", value: &UHugeInt{Lower: math.MaxUint64, Upper: math.MaxUint64}, want: `340282366920938463463374607431768211455`},
	{name: "nested huge integers", value: []any{HugeInt{Lower: 5}, UHugeInt{Lower: 7}}, want: `[5,7]`},
	{name: "nil HugeInt is NULL", value: (*HugeInt)(nil), want: nil},
	{name: "nil UHugeInt is NULL", value: (*UHugeInt)(nil), want: nil},
	{name: "nil is NULL", value: nil, want: nil},
}

func TestQueryAppenderColumnTypeInfoJSON(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)

	db := sql.OpenDB(c)
	defer closeDbWrapper(t, db)

	_, err := db.Exec(`CREATE TABLE query_appended (id INTEGER, j JSON)`)
	require.NoError(t, err)
	_, err = db.Exec(`CREATE TABLE table_appended (id INTEGER, j JSON)`)
	require.NoError(t, err)

	// The JSON TypeInfo keeps its alias, so the query appender marshals values
	// like the table appender does for a JSON column.
	intInfo, err := NewTypeInfo(TYPE_INTEGER)
	require.NoError(t, err)
	jsonInfo := columnTypeInfo(t, db, `SELECT j FROM query_appended`)
	require.Equal(t, aliasJSON, jsonInfo.Alias())
	colTypes := []TypeInfo{intInfo, jsonInfo}

	conn := openDriverConnWrapper(t, c)
	defer closeDriverConnWrapper(t, &conn)

	for i, tt := range jsonWriteTests {
		t.Run(tt.name, func(t *testing.T) {
			id := int32(i)

			a := newQueryAppenderWrapper(t, &conn,
				`INSERT INTO query_appended SELECT col1, col2 FROM appended_data`, "", colTypes, []string{})
			require.NoError(t, a.AppendRow(id, tt.value))
			closeAppenderWrapper(t, a)

			a = newTableAppenderWrapper(t, &conn,
				`INSERT INTO table_appended SELECT col1, col2 FROM appended_data`, "", "", "table_appended", []string{})
			require.NoError(t, a.AppendRow(id, tt.value))
			closeAppenderWrapper(t, a)

			for _, table := range []string{"query_appended", "table_appended"} {
				var got any
				require.NoError(t, db.QueryRow(`SELECT j::VARCHAR FROM `+table+` WHERE id = ?`, id).Scan(&got))
				require.Equal(t, tt.want, got, table)
			}
		})
	}
}

func TestAppendChunks(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
		CREATE TABLE test (
			id BIGINT,
			uint8 UTINYINT
	  	)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Test appending a few data chunks.
	rowCount := GetDataChunkCapacity() * 5
	type row struct {
		ID    int64
		UInt8 uint8
	}

	rowsToAppend := make([]row, rowCount)
	for i := range rowCount {
		rowsToAppend[i] = row{ID: int64(i), UInt8: uint8(randInt(0, 255))}
		require.NoError(t, a.AppendRow(rowsToAppend[i].ID, rowsToAppend[i].UInt8))
	}
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT * FROM test ORDER BY id`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		r := row{}
		require.NoError(t, res.Scan(&r.ID, &r.UInt8))
		require.Equal(t, rowsToAppend[i], r)
		i++
	}
	require.Equal(t, rowCount, i)
}

func TestAppenderList(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
	CREATE TABLE test (
		string_list VARCHAR[],
		int_list INTEGER[]
	)`)
	defer cleanupAppender(t, c, db, conn, a)

	rowsToAppend := make([]nestedDataRow, 10)
	for i := range 10 {
		rowsToAppend[i].stringList = []string{"a", "b", "c"}
		rowsToAppend[i].intList = []int32{1, 2, 3}
	}

	for _, row := range rowsToAppend {
		require.NoError(t, a.AppendRow(row.stringList, row.intList))
	}
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT * FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var r resultRow
		require.NoError(t, res.Scan(&r.stringList, &r.intList))
		require.Equal(t, rowsToAppend[i].stringList, castList[string](r.stringList))
		require.Equal(t, rowsToAppend[i].intList, castList[int32](r.intList))
		i++
	}
	require.Equal(t, 10, i)
}

func TestAppenderArray(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (string_array VARCHAR[3])`)
	defer cleanupAppender(t, c, db, conn, a)

	count := 10
	expected := Composite[[3]string]{[3]string{"a", "b", "c"}}
	for range count {
		require.NoError(t, a.AppendRow([]string{"a", "b", "c"}))
		require.NoError(t, a.AppendRow(expected.Get()))
	}
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT * FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var r Composite[[3]string]
		require.NoError(t, res.Scan(&r))
		require.Equal(t, expected, r)
		i++
	}
	require.Equal(t, 2*count, i)
}

func TestErrAppenderArrayLength(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (string_array VARCHAR[3])`)
	defer cleanupAppender(t, c, db, conn, a)

	err := a.AppendRow([]string{"a", "b"})
	require.ErrorContains(t, err, "invalid input: expected array of length 3, got array of length 2")
}

func TestAppenderNested(t *testing.T) {
	for _, appenderType := range appenderTypes {
		func() {
			c, db, conn, a := prepareAppender(t, appenderType, createNestedDataTableSQL)
			defer cleanupAppender(t, c, db, conn, a)

			const rowCount = 1000
			rowsToAppend := prepareNestedData(rowCount)
			appendNestedData(t, a, rowsToAppend)

			// Verify results.
			res, err := db.QueryContext(context.Background(), `SELECT * FROM test ORDER BY id`)
			require.NoError(t, err)
			defer closeRowsWrapper(t, res)

			i := 0
			for res.Next() {
				var r resultRow
				require.NoError(t, res.Scan(
					&r.ID,
					&r.stringList,
					&r.intList,
					&r.nestedIntList,
					&r.tripleNestedIntList,
					&r.simpleStruct,
					&r.wrappedStruct,
					&r.doubleWrappedStruct,
					&r.structList,
					&r.structWithList,
					&r.mix,
					&r.mixList,
				))

				require.Equal(t, rowsToAppend[i].ID, r.ID)
				require.Equal(t, rowsToAppend[i].stringList, castList[string](r.stringList))
				require.Equal(t, rowsToAppend[i].intList, castList[int32](r.intList))

				strRes := fmt.Sprintf("%v", r.nestedIntList)
				require.Equal(t, "[[1 2 3] [4 5 6]]", strRes)
				strRes = fmt.Sprintf("%v", r.tripleNestedIntList)
				require.Equal(t, "[[[1 2 3] [4 5 6]] [[7 8 9] [10 11 12]]]", strRes)

				require.Equal(t, rowsToAppend[i].simpleStruct, castMapToStruct[simpleStruct](t, r.simpleStruct))
				require.Equal(t, rowsToAppend[i].wrappedStruct, castMapToStruct[wrappedStruct](t, r.wrappedStruct))
				require.Equal(t, rowsToAppend[i].doubleWrappedStruct, castMapToStruct[doubleWrappedStruct](t, r.doubleWrappedStruct))

				require.Equal(t, rowsToAppend[i].structList, castMapListToStruct[simpleStruct](t, r.structList))
				require.Equal(t, rowsToAppend[i].structWithList, castMapToStruct[structWithList](t, r.structWithList))
				require.Equal(t, rowsToAppend[i].mix, castMapToStruct[mixedStruct](t, r.mix))
				require.Equal(t, rowsToAppend[i].mixList, castMapListToStruct[mixedStruct](t, r.mixList))

				i++
			}
			require.Equal(t, rowCount, i)
		}()
	}
}

func TestAppenderNullList(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (int_slice VARCHAR[][][])`)
	defer cleanupAppender(t, c, db, conn, a)

	require.NoError(t, a.AppendRow([][][]string{{{}}}))
	require.NoError(t, a.AppendRow([][][]string{{{"1", "2", "3"}, {"4", "5", "6"}}}))
	require.NoError(t, a.AppendRow([][][]string{{{"1"}, nil}}))
	require.NoError(t, a.AppendRow(nil))
	require.NoError(t, a.AppendRow([][][]string{nil, {{"2"}}}))
	require.NoError(t, a.AppendRow([][][]string{{nil, {"3"}}, {{"4"}}}))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT int_slice FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	var strResult []string
	strResult = append(strResult, "[[[]]]")
	strResult = append(strResult, "[[[1 2 3] [4 5 6]]]")
	strResult = append(strResult, "[[[1] <nil>]]")
	strResult = append(strResult, "<nil>")
	strResult = append(strResult, "[<nil> [[2]]]")
	strResult = append(strResult, "[[<nil> [3]] [[4]]]")

	i := 0
	for res.Next() {
		var strS string
		var intS []any
		err := res.Scan(&intS)
		if err != nil {
			strS = "<nil>"
		} else {
			strS = fmt.Sprintf("%v", intS)
		}

		require.Equal(t, strResult[i], strS, "row %d: expected %v, got %v", i, strResult[i], strS)
		i++
	}
}

func TestAppenderNullStruct(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
	CREATE TABLE test (
		simple_struct STRUCT(a INT, B VARCHAR)
	)`)
	defer cleanupAppender(t, c, db, conn, a)

	require.NoError(t, a.AppendRow(simpleStruct{1, "hello"}))
	require.NoError(t, a.AppendRow(nil))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT simple_struct FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var row any
		err := res.Scan(&row)
		switch i {
		case 0:
			require.NoError(t, err)
		case 1:
			require.Nil(t, row)
		}
		i++
	}
}

func TestAppenderNestedNullStruct(t *testing.T) {
	for _, appenderType := range appenderTypes {
		func() {
			c, db, conn, a := prepareAppender(t, appenderType, `
	CREATE TABLE test (
		double_wrapped_struct STRUCT(
				X VARCHAR,
				Y STRUCT(
					N VARCHAR,
					M STRUCT(
						a INT,
						B VARCHAR
					)
				)
			)
	)`)
			defer cleanupAppender(t, c, db, conn, a)

			require.NoError(t, a.AppendRow(doubleWrappedStruct{
				"so much nesting",
				wrappedStruct{
					"wrapped",
					simpleStruct{1, "foo"},
				},
			}))
			require.NoError(t, a.AppendRow(nil))
			require.NoError(t, a.AppendRow(doubleWrappedStruct{
				"now we are done nesting NULLs",
				wrappedStruct{
					"unwrap",
					simpleStruct{21, "bar"},
				},
			}))
			require.NoError(t, a.Flush())

			// Verify results.
			res, err := db.QueryContext(context.Background(), `SELECT double_wrapped_struct FROM test`)
			require.NoError(t, err)
			defer closeRowsWrapper(t, res)

			i := 0
			for res.Next() {
				var row any
				err := res.Scan(&row)
				if i == 1 {
					require.Nil(t, row)
				} else {
					require.NoError(t, err)
				}
				i++
			}
		}()
	}
}

func TestAppenderNullIntAndString(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (id BIGINT, str VARCHAR)`)
	defer cleanupAppender(t, c, db, conn, a)

	require.NoError(t, a.AppendRow(int64(32), "hello"))
	require.NoError(t, a.AppendRow(nil, nil))
	require.NoError(t, a.AppendRow(nil, "half valid thingy"))
	require.NoError(t, a.AppendRow(int64(60), nil))
	require.NoError(t, a.AppendRow(int64(42), "valid again"))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT * FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var id int
		var str string
		err := res.Scan(
			&id,
			&str,
		)
		if i == 0 {
			require.NoError(t, err)
			require.Equal(t, 32, id)
			require.Equal(t, "hello", str)
		} else if i > 0 && i < 4 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Equal(t, 42, id)
			require.Equal(t, "valid again", str)
		}
		i++
	}
}

func TestAppenderNullableValues(t *testing.T) {
	timestamp := time.Date(2026, 11, 17, 12, 34, 56, 123456000, time.UTC)
	tests := []struct {
		name, sqlType, want string
		valid, invalid      driver.Value
	}{
		{"NullString", "VARCHAR", "nullable", sql.NullString{String: "nullable", Valid: true}, sql.NullString{String: "ignored"}},
		{"NullInt64", "BIGINT", "1234567890123", sql.NullInt64{Int64: 1234567890123, Valid: true}, sql.NullInt64{Int64: 99}},
		{"NullInt32", "INTEGER", "-12000", sql.NullInt32{Int32: -12000, Valid: true}, sql.NullInt32{Int32: 99}},
		{"NullInt16", "SMALLINT", "1234", sql.NullInt16{Int16: 1234, Valid: true}, sql.NullInt16{Int16: 99}},
		{"NullByte", "UTINYINT", "200", sql.NullByte{Byte: 200, Valid: true}, sql.NullByte{Byte: 99}},
		{"NullFloat64", "DOUBLE", "-12.75", sql.NullFloat64{Float64: -12.75, Valid: true}, sql.NullFloat64{Float64: 99}},
		{"NullBool", "BOOLEAN", "false", sql.NullBool{Bool: false, Valid: true}, sql.NullBool{Bool: true}},
		{"NullTime", "TIMESTAMP", "2026-11-17 12:34:56.123456", sql.NullTime{Time: timestamp, Valid: true}, sql.NullTime{Time: timestamp}},
		{"Null[string]", "VARCHAR", "generic", sql.Null[string]{V: "generic", Valid: true}, sql.Null[string]{V: "ignored"}},
		{"Null[int64]", "BIGINT", "-5678", sql.Null[int64]{V: -5678, Valid: true}, sql.Null[int64]{V: 99}},
		{"pointer", "VARCHAR", "pointer", &sql.NullString{String: "pointer", Valid: true}, (*sql.NullString)(nil)},
		{"JSON", "JSON", `"nullable"`, sql.NullString{String: "nullable", Valid: true}, sql.NullString{String: "ignored"}},
		{"Valuer before MarshalJSON", "JSON", `"valuer"`, appenderValuer{value: "valuer"}, appenderValuer{}},
	}
	for _, appenderType := range appenderTypes {
		for _, tt := range tests {
			t.Run(appenderType+"/"+tt.name, func(t *testing.T) {
				c, db, conn, a := prepareAppender(t, appenderType,
					`CREATE TABLE test (id INTEGER, value `+tt.sqlType+`)`)
				defer cleanupAppender(t, c, db, conn, a)

				for i, value := range []driver.Value{tt.valid, tt.invalid, tt.valid} {
					require.NoError(t, a.AppendRow(i, value))
				}
				require.NoError(t, a.Flush())

				rows, err := db.Query(`SELECT value::VARCHAR FROM test ORDER BY id`)
				require.NoError(t, err)
				defer closeRowsWrapper(t, rows)
				var got []any
				for rows.Next() {
					var value any
					require.NoError(t, rows.Scan(&value))
					got = append(got, value)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []any{tt.want, nil, tt.want}, got)
			})
		}
	}
}

type appenderValuer struct {
	value driver.Value
	err   error
}

func (v appenderValuer) Value() (driver.Value, error) {
	return v.value, v.err
}

func (appenderValuer) MarshalJSON() ([]byte, error) {
	return []byte(`"marshaler"`), nil
}

func TestAppenderValuerError(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault,
		`CREATE TABLE test (str VARCHAR, num BIGINT)`)
	defer cleanupAppender(t, c, db, conn, a)

	valuerErr := errors.New("cannot convert value")
	err := a.AppendRow(nil, appenderValuer{value: int64(99), err: valuerErr})
	require.ErrorIs(t, err, valuerErr)
	require.ErrorContains(t, err, "at row 0, col 1:")
	require.ErrorContains(t, err, `(column: "num")`)
	require.NoError(t, a.AppendRow("recovered", appenderValuer{value: int64(42)}))
	require.NoError(t, a.Flush())

	var str string
	var num, count int64
	require.NoError(t, db.QueryRow(`SELECT str, num, count(*) OVER () FROM test`).Scan(&str, &num, &count))
	require.Equal(t, "recovered", str)
	require.Equal(t, int64(42), num)
	require.Equal(t, int64(1), count)
}

type pointerStruct struct {
	A *int64  `db:"a"`
	B *string `db:"b"`
}

type pointerMarshaler struct{}

func (*pointerMarshaler) MarshalJSON() ([]byte, error) {
	return []byte(`"pointer receiver"`), nil
}

func TestAppenderPointerValues(t *testing.T) {
	one := int64(1)
	onePtr := &one
	key, text := "k", "x"
	id := UUID(uuid.MustParse("123e4567-e89b-12d3-a456-426614174000"))

	// Pointers write the values they point to, or NULL if nil.
	tests := []struct {
		name, sqlType string
		value         driver.Value
		want          any
	}{
		{"pointer", "BIGINT", &one, "1"},
		{"nil pointer", "BIGINT", (*int64)(nil), nil},
		{"pointer to pointer", "BIGINT", &onePtr, "1"},
		{"list", "BIGINT[]", []*int64{&one, nil}, "[1, NULL]"},
		{"list in any", "BIGINT[]", []any{int64(1), (*int64)(nil)}, "[1, NULL]"},
		{"nested list", "BIGINT[][]", [][]*int64{{&one, nil}, nil}, "[[1, NULL], NULL]"},
		{"array", "BIGINT[2]", [2]*int64{&one, nil}, "[1, NULL]"},
		{"struct fields", "STRUCT(a BIGINT, b VARCHAR)", map[string]any{"a": &one, "b": (*string)(nil)}, "{'a': 1, 'b': NULL}"},
		{"Go struct fields", "STRUCT(a BIGINT, b VARCHAR)", pointerStruct{A: &one, B: &text}, "{'a': 1, 'b': x}"},
		{"list of Go struct pointers", "STRUCT(a BIGINT, b VARCHAR)[]", []*pointerStruct{{A: &one}, nil}, "[{'a': 1, 'b': NULL}, NULL]"},
		{"map key and value", "MAP(VARCHAR, BIGINT)", OrderedMap{[]any{&key, "n"}, []any{&one, (*int64)(nil)}}, "{k=1, n=NULL}"},
		{"union value", "UNION(num BIGINT, str VARCHAR)", Union{Tag: "num", Value: &one}, "1"},
		{"big.Int list", "HUGEINT[]", []*big.Int{big.NewInt(1), nil}, "[1, NULL]"},
		{"UUID list", "UUID[]", []*UUID{&id, nil}, "[123e4567-e89b-12d3-a456-426614174000, NULL]"},
		{"JSON nil pointer", "JSON", (*pointerMarshaler)(nil), nil},
		{"JSON list", "JSON[]", []*pointerMarshaler{{}, nil}, `["pointer receiver", NULL]`},
	}
	for _, appenderType := range appenderTypes {
		for _, tt := range tests {
			t.Run(appenderType+"/"+tt.name, func(t *testing.T) {
				c, db, conn, a := prepareAppender(t, appenderType, `CREATE TABLE test (value `+tt.sqlType+`)`)
				defer cleanupAppender(t, c, db, conn, a)

				require.NoError(t, a.AppendRow(tt.value))
				require.NoError(t, a.Flush())

				var got any
				require.NoError(t, db.QueryRow(`SELECT value::VARCHAR FROM test`).Scan(&got))
				require.Equal(t, tt.want, got)
			})
		}
	}
}

type valuerStruct struct {
	A sql.NullInt64  `db:"a"`
	B sql.NullString `db:"b"`
}

func TestAppenderValuerElements(t *testing.T) {
	id := uuid.MustParse("123e4567-e89b-12d3-a456-426614174000")

	// Valuers write their values, and named types their underlying types.
	tests := []struct {
		name, sqlType string
		value         driver.Value
		want          any
	}{
		{"sql.Null list", "BIGINT[]", []sql.Null[int64]{{V: 1, Valid: true}, {}}, "[1, NULL]"},
		{"custom nullable list", "VARCHAR[]", []testNullable[string]{{V: "a", Valid: true}, {}}, "[a, NULL]"},
		{"pointers to Valuers", "BIGINT[]", []*sql.NullInt64{{Int64: 1, Valid: true}, nil}, "[1, NULL]"},
		{"array", "BIGINT[2]", [2]sql.NullInt64{{Int64: 1, Valid: true}}, "[1, NULL]"},
		{"struct fields", "STRUCT(a BIGINT, b VARCHAR)", map[string]any{"a": sql.NullInt64{Int64: 1, Valid: true}, "b": sql.NullString{}}, "{'a': 1, 'b': NULL}"},
		{"Go struct fields", "STRUCT(a BIGINT, b VARCHAR)[]", []valuerStruct{{A: sql.NullInt64{Int64: 1, Valid: true}}}, "[{'a': 1, 'b': NULL}]"},
		{"map key and value", "MAP(VARCHAR, BIGINT)", OrderedMap{[]any{sql.NullString{String: "k", Valid: true}}, []any{sql.NullInt64{}}}, "{k=NULL}"},
		{"union value", "UNION(num BIGINT, str VARCHAR)", Union{Tag: "str", Value: sql.NullString{String: "x", Valid: true}}, "x"},
		{"uuid.UUID", "UUID", id, id.String()},
		{"uuid.UUID list", "UUID[]", []uuid.UUID{id}, "[" + id.String() + "]"},
		{"named string", "VARCHAR", namedVarchar("a"), "a"},
		{"named string list", "VARCHAR[]", []namedVarchar{"a"}, "[a]"},
		{"named integer list", "SMALLINT[]", []namedInt16{1}, "[1]"},
		{"named byte slice list", "VARCHAR[]", []namedBytes{namedBytes("x")}, "[x]"},
		{"named byte slice into BLOB", "BLOB", namedBytes("a\x00b"), `a\x00b`},
		{"named byte slice into VARCHAR", "VARCHAR", namedBytes("ab"), "ab"},
		{"named byte slice into UTINYINT[]", "UTINYINT[]", namedBytes("ab"), "[97, 98]"},
		{"named string ENUM", "ENUM('a', 'b')", namedVarchar("b"), "b"},
		{"JSON Valuer list", "JSON[]", []jsonTextValuer{jsonTextValuer(`{"a":1}`), nil}, `["{\"a\":1}", NULL]`},
		{"JSON raw message list", "JSON[]", []json.RawMessage{json.RawMessage(`{"a":1}`)}, `[{"a":1}]`},
	}
	for _, appenderType := range appenderTypes {
		for _, tt := range tests {
			t.Run(appenderType+"/"+tt.name, func(t *testing.T) {
				c, db, conn, a := prepareAppender(t, appenderType, `CREATE TABLE test (value `+tt.sqlType+`)`)
				defer cleanupAppender(t, c, db, conn, a)

				require.NoError(t, a.AppendRow(tt.value))
				require.NoError(t, a.Flush())

				var got any
				require.NoError(t, db.QueryRow(`SELECT value::VARCHAR FROM test`).Scan(&got))
				require.Equal(t, tt.want, got)
			})
		}
	}

	t.Run("Valuer error", func(t *testing.T) {
		c, db, conn, a := prepareAppender(t, appenderTypeDefault,
			`CREATE TABLE test (l BIGINT[], s STRUCT(a BIGINT), m MAP(BIGINT, BIGINT))`)
		defer cleanupAppender(t, c, db, conn, a)

		valuerErr := errors.New("cannot convert value")
		failing := appenderValuer{err: valuerErr}
		require.ErrorIs(t, a.AppendRow([]any{failing}, nil, nil), valuerErr)
		require.ErrorIs(t, a.AppendRow(nil, map[string]any{"a": failing}, nil), valuerErr)
		require.ErrorIs(t, a.AppendRow(nil, nil, OrderedMap{[]any{int64(1)}, []any{failing}}), valuerErr)
	})
}

func TestAppenderRowAfterFailedRow(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
	CREATE TABLE test (
		i INT,
		s VARCHAR,
		st STRUCT(a INT, b INT),
		arr STRUCT(x INT)[2],
		u UNION(num INT, str VARCHAR),
		l INT[],
		m MAP(VARCHAR, INT),
		last INT
	)`)
	defer cleanupAppender(t, c, db, conn, a)

	st := map[string]any{"a": int32(1), "b": int32(2)}
	arr := []any{map[string]any{"x": int32(3)}, map[string]any{"x": int32(4)}}
	l := []any{int32(5), int32(6)}
	m := Map{"k": int32(7)}

	// A row buffered before the failures must survive them.
	require.NoError(t, a.AppendRow(int32(0), "w", st, arr, Union{Tag: "num", Value: int32(0)}, l, m, int32(0)))

	// Each row writes NULLs into the slot that the next row reuses, then fails:
	// in top-level columns, the UNION, and LIST and MAP children, failing in the
	// last column; in a STRUCT field; and in a STRUCT inside an ARRAY.
	require.Error(t, a.AppendRow(nil, nil, nil, nil, Union{Tag: "num", Value: int32(1)},
		[]any{nil}, Map{"k": nil}, "bad"))
	require.Error(t, a.AppendRow(int32(1), "x", map[string]any{"a": nil, "b": "bad"}, arr, nil, l, m, int32(8)))
	require.Error(t, a.AppendRow(int32(1), "x", st, []any{map[string]any{"x": nil}, map[string]any{"x": "bad"}},
		nil, l, m, int32(8)))

	// The retried row reuses the failed rows' slot.
	require.NoError(t, a.AppendRow(int32(1), "x", st, arr, Union{Tag: "str", Value: "y"}, l, m, int32(8)))
	require.NoError(t, a.Flush())

	res, err := db.Query(`SELECT row(i, s, st, arr, u, l, m, last)::VARCHAR FROM test ORDER BY i`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	var got []string
	for res.Next() {
		var row string
		require.NoError(t, res.Scan(&row))
		got = append(got, row)
	}
	require.NoError(t, res.Err())
	require.Equal(t, []string{
		"(0, w, {'a': 1, 'b': 2}, [{'x': 3}, {'x': 4}], 0, [5, 6], {k=7}, 0)",
		"(1, x, {'a': 1, 'b': 2}, [{'x': 3}, {'x': 4}], y, [5, 6], {k=7}, 8)",
	}, got)
}

func TestAppenderUUID(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (id UUID)`)
	defer cleanupAppender(t, c, db, conn, a)

	id := UUID(uuid.New())
	otherId := UUID(uuid.New())
	require.NoError(t, a.AppendRow(id))
	require.NoError(t, a.AppendRow(&otherId))
	require.NoError(t, a.AppendRow((*UUID)(nil)))
	require.NoError(t, a.AppendRow(nil))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT id FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		if i == 0 {
			var r UUID
			require.NoError(t, res.Scan(&r))
			require.Equal(t, id, r)
		} else {
			var r *UUID
			require.NoError(t, res.Scan(&r))
			if i == 1 {
				require.Equal(t, otherId, *r)
			} else {
				require.Nil(t, r)
			}
		}
		i++
	}
}

func testAppenderEnum(t *testing.T, dictSize int) {
	enumVal := func(i int) string {
		return fmt.Sprintf("enum_%04d", i)
	}

	values := make([]string, dictSize)
	for i := range values {
		values[i] = fmt.Sprintf(`'%s'`, enumVal(i))
	}
	ddl := fmt.Sprintf(`CREATE TABLE test (val ENUM(%s))`, strings.Join(values, ","))
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, ddl)
	defer cleanupAppender(t, c, db, conn, a)

	first := enumVal(0)
	last := enumVal(dictSize - 1)
	require.NoError(t, a.AppendRow(first))
	require.NoError(t, a.AppendRow(last))
	require.NoError(t, a.AppendRow(nil))
	err := a.AppendRow("not_in_enum")
	require.ErrorContains(
		t,
		err,
		"invalid input: expected value in enum dictionary, got not_in_enum",
	)
	require.NoError(t, a.Flush())

	res, err := db.QueryContext(context.Background(), `SELECT val FROM test ORDER BY val NULLS LAST`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	var rows []*string
	for res.Next() {
		var r *string
		require.NoError(t, res.Scan(&r))
		rows = append(rows, r)
	}
	require.Len(t, rows, 3)
	require.Equal(t, first, *rows[0])
	require.Equal(t, last, *rows[1])
	require.Nil(t, rows[2])
}

func TestAppenderEnum(t *testing.T) {
	t.Run("utinyint_dict", func(t *testing.T) { testAppenderEnum(t, 4) })
	// More than 256 dictionary entries force a USMALLINT internal type.
	t.Run("usmallint_dict", func(t *testing.T) { testAppenderEnum(t, 300) })
	// More than 65536 dictionary entries force a UINTEGER internal type.
	t.Run("uinteger_dict", func(t *testing.T) { testAppenderEnum(t, 65540) })
}

func newAppenderHugeIntTest[T numericType](val T, expected *big.Int, db *sql.DB, a *Appender) func(t *testing.T) {
	return func(t *testing.T) {
		require.NoError(t, a.AppendRow(val, t.Name()))
		require.NoError(t, a.Flush())

		res := db.QueryRowContext(context.Background(), `SELECT val FROM test WHERE id == ?`, t.Name())

		var r *big.Int
		require.NoError(t, res.Scan(&r))
		require.Equal(t, expected, r)
	}
}

func newAppenderHugeIntFloatTest[T float32 | float64](val T, lower, upper *big.Int, db *sql.DB, a *Appender) func(t *testing.T) {
	return func(t *testing.T) {
		require.NoError(t, a.AppendRow(val, t.Name()))
		require.NoError(t, a.Flush())

		res := db.QueryRowContext(context.Background(), `SELECT val FROM test WHERE id == ?`, t.Name())

		var r *big.Int
		require.NoError(t, res.Scan(&r))
		require.GreaterOrEqual(t, r.Cmp(lower), 0, "result %v should be >= lower bound %v", r, lower)
		require.LessOrEqual(t, r.Cmp(upper), 0, "result %v should be <= upper bound %v", r, upper)
	}
}

func testAppenderSignedHugeInt(t *testing.T, sqlType string) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (val `+sqlType+`, id VARCHAR)`)
	defer cleanupAppender(t, c, db, conn, a)

	tests := map[string]func(t *testing.T){
		"max_int8":   newAppenderHugeIntTest[int8](math.MaxInt8, big.NewInt(math.MaxInt8), db, a),
		"max_int16":  newAppenderHugeIntTest[int16](math.MaxInt16, big.NewInt(math.MaxInt16), db, a),
		"max_int32":  newAppenderHugeIntTest[int32](math.MaxInt32, big.NewInt(math.MaxInt32), db, a),
		"max_int64":  newAppenderHugeIntTest[int64](math.MaxInt64, big.NewInt(math.MaxInt64), db, a),
		"max_uint8":  newAppenderHugeIntTest[uint8](math.MaxUint8, big.NewInt(math.MaxUint8), db, a),
		"max_uint16": newAppenderHugeIntTest[uint16](math.MaxUint16, big.NewInt(math.MaxUint16), db, a),
		"max_uint32": newAppenderHugeIntTest[uint32](math.MaxUint32, big.NewInt(math.MaxUint32), db, a),
		"max_uint64": newAppenderHugeIntTest[uint64](math.MaxUint64, new(big.Int).SetUint64(math.MaxUint64), db, a),
		"min_int8":   newAppenderHugeIntTest[int8](math.MinInt8, big.NewInt(math.MinInt8), db, a),
		"min_int16":  newAppenderHugeIntTest[int16](math.MinInt16, big.NewInt(math.MinInt16), db, a),
		"min_int32":  newAppenderHugeIntTest[int32](math.MinInt32, big.NewInt(math.MinInt32), db, a),
		"min_int64":  newAppenderHugeIntTest[int64](math.MinInt64, big.NewInt(math.MinInt64), db, a),
		// Use values > int64 max (~9.2e18) to test the overflow fix
		"float32": newAppenderHugeIntFloatTest[float32](1e19, big.NewInt(9e18), new(big.Int).Mul(big.NewInt(11), big.NewInt(1e18)), db, a),
		"float64": newAppenderHugeIntFloatTest[float64](1e20, new(big.Int).Mul(big.NewInt(99), big.NewInt(1e18)), new(big.Int).Mul(big.NewInt(101), big.NewInt(1e18)), db, a),
	}
	for name, test := range tests {
		t.Run(name, test)
	}
}

func TestAppenderHugeInt(t *testing.T) {
	testAppenderSignedHugeInt(t, "HUGEINT")
}

func TestAppenderUHugeInt(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (val UHUGEINT, id VARCHAR)`)
	defer cleanupAppender(t, c, db, conn, a)

	tests := map[string]func(t *testing.T){
		"max_uint8":  newAppenderHugeIntTest[uint8](math.MaxUint8, big.NewInt(math.MaxUint8), db, a),
		"max_uint16": newAppenderHugeIntTest[uint16](math.MaxUint16, big.NewInt(math.MaxUint16), db, a),
		"max_uint32": newAppenderHugeIntTest[uint32](math.MaxUint32, big.NewInt(math.MaxUint32), db, a),
		"max_uint64": newAppenderHugeIntTest[uint64](math.MaxUint64, new(big.Int).SetUint64(math.MaxUint64), db, a),
		"max_int8":   newAppenderHugeIntTest[int8](math.MaxInt8, big.NewInt(math.MaxInt8), db, a),
		"max_int16":  newAppenderHugeIntTest[int16](math.MaxInt16, big.NewInt(math.MaxInt16), db, a),
		"max_int32":  newAppenderHugeIntTest[int32](math.MaxInt32, big.NewInt(math.MaxInt32), db, a),
		"max_int64":  newAppenderHugeIntTest[int64](math.MaxInt64, big.NewInt(math.MaxInt64), db, a),
		"float32":    newAppenderHugeIntFloatTest[float32](1e19, big.NewInt(9e18), new(big.Int).Mul(big.NewInt(11), big.NewInt(1e18)), db, a),
		"float64":    newAppenderHugeIntFloatTest[float64](1e20, new(big.Int).Mul(big.NewInt(99), big.NewInt(1e18)), new(big.Int).Mul(big.NewInt(101), big.NewInt(1e18)), db, a),
	}
	for name, test := range tests {
		t.Run(name, test)
	}
}

func TestAppenderHugeIntValues(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (h HUGEINT, u UHUGEINT)`)
	defer cleanupAppender(t, c, db, conn, a)

	// These are range checks, not bit reinterpretations. A failed append must
	// not leave a partial row behind.
	require.ErrorContains(t, a.AppendRow(UHugeInt{Upper: 1 << 63}, UHugeInt{}), "too big for HUGEINT")
	require.ErrorContains(t, a.AppendRow(HugeInt{}, HugeInt{Upper: -1}), "negative")

	tests := []struct {
		huge, uhuge any
		wantH       string
		wantU       string
	}{
		{HugeInt{Lower: 5, Upper: -2}, UHugeInt{Lower: 7, Upper: 3}, "-36893488147419103227", "55340232221128654855"},
		{
			&HugeInt{Upper: math.MinInt64}, &UHugeInt{Lower: math.MaxUint64, Upper: math.MaxUint64},
			"-170141183460469231731687303715884105728", "340282366920938463463374607431768211455",
		},
		{
			UHugeInt{Lower: math.MaxUint64, Upper: math.MaxInt64},
			HugeInt{Lower: 5, Upper: 2},
			"170141183460469231731687303715884105727", "36893488147419103237",
		},
		{(*HugeInt)(nil), (*UHugeInt)(nil), "", ""},
	}
	for _, tt := range tests {
		require.NoError(t, a.AppendRow(tt.huge, tt.uhuge))
	}
	require.NoError(t, a.Flush())
	rows, err := db.Query(`SELECT h, u FROM test ORDER BY rowid`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)
	for _, tt := range tests {
		require.True(t, rows.Next())
		var h, u *big.Int
		require.NoError(t, rows.Scan(&h, &u))
		if tt.wantH == "" {
			require.Nil(t, h)
			require.Nil(t, u)
		} else {
			require.Equal(t, tt.wantH, h.String())
			require.Equal(t, tt.wantU, u.String())
		}
	}
	require.False(t, rows.Next())
	require.NoError(t, rows.Err())
}

func TestAppenderBigNum(t *testing.T) {
	testAppenderSignedHugeInt(t, "BIGNUM")

	t.Run("hugeint values", func(t *testing.T) {
		c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (v BIGNUM)`)
		defer cleanupAppender(t, c, db, conn, a)

		tests := []struct {
			value any
			want  any
		}{
			{HugeInt{Lower: 5, Upper: -2}, "-36893488147419103227"},
			{&HugeInt{Upper: math.MinInt64}, "-170141183460469231731687303715884105728"},
			{UHugeInt{Lower: 1, Upper: 1 << 63}, "170141183460469231731687303715884105729"},
			{&UHugeInt{Lower: math.MaxUint64, Upper: math.MaxUint64}, "340282366920938463463374607431768211455"},
			{(*HugeInt)(nil), nil},
			{(*UHugeInt)(nil), nil},
		}
		for _, tt := range tests {
			require.NoError(t, a.AppendRow(tt.value))
		}
		require.NoError(t, a.Flush())
		rows, err := db.Query(`SELECT v::VARCHAR FROM test ORDER BY rowid`)
		require.NoError(t, err)
		defer closeRowsWrapper(t, rows)
		for _, tt := range tests {
			require.True(t, rows.Next())
			var got any
			require.NoError(t, rows.Scan(&got))
			require.Equal(t, tt.want, got)
			var bound any
			require.NoError(t, db.QueryRow(`SELECT ?::BIGNUM::VARCHAR`, tt.value).Scan(&bound))
			require.Equal(t, tt.want, bound)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	})
}

func TestAppenderTsNs(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (timestamp TIMESTAMP_NS)`)
	defer cleanupAppender(t, c, db, conn, a)

	ts := time.Date(2022, time.January, 1, 12, 0, 33, 242, time.UTC)
	require.NoError(t, a.AppendRow(ts))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT timestamp FROM test`)

	var r time.Time
	require.NoError(t, res.Scan(&r))
	require.Equal(t, ts, r)
}

func TestAppenderDate(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (date DATE)`)
	defer cleanupAppender(t, c, db, conn, a)

	ts := time.Date(1996, time.July, 23, 11, 42, 23, 123, time.UTC)
	require.NoError(t, a.AppendRow(ts))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT date FROM test`)

	var r time.Time
	require.NoError(t, res.Scan(&r))
	require.Equal(t, ts.Year(), r.Year())
	require.Equal(t, ts.Month(), r.Month())
	require.Equal(t, ts.Day(), r.Day())
}

func TestAppenderTime(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (time TIME)`)
	defer cleanupAppender(t, c, db, conn, a)

	ts := time.Date(1996, time.July, 23, 11, 42, 23, 123000, time.UTC)
	require.NoError(t, a.AppendRow(ts))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT time FROM test`)

	var r time.Time
	require.NoError(t, res.Scan(&r))
	base := time.Date(1, time.January, 1, 11, 42, 23, 123000, time.UTC)
	require.Equal(t, base.UnixMicro(), r.UnixMicro())
}

func TestAppenderTimeMicros(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (id INT, time TIME)`)
	defer cleanupAppender(t, c, db, conn, a)

	// A mapping.Time is appended as is, including TIME '24:00:00'.
	// A time.Time keeps only its clock, so midnight of the next day is 00:00:00.
	want := []string{"00:00:00", "24:00:00", "00:00:00", "00:00:00", "12:34:56.789012", "12:34:56.789012"}
	require.NoError(t, a.AppendRow(int32(0), mapping.NewTime(0)))

	// Reject the second column after writing an ID, then flush and reuse the appender.
	for _, micros := range []int64{-1, 86_400_000_001} {
		err := a.AppendRow(int32(-1), mapping.NewTime(micros))
		require.ErrorIs(t, err, errAppenderAppendRow)
		require.ErrorContains(t, err, convertErrMsg)
		require.NoError(t, a.Flush())
	}

	require.NoError(t, a.AppendRow(int32(1), mapping.NewTime(86_400_000_000)))
	require.NoError(t, a.AppendRow(int32(2), time.Date(1, time.January, 2, 0, 0, 0, 0, time.UTC)))
	require.NoError(t, a.AppendRow(int32(3), time.Date(1970, time.January, 2, 0, 0, 0, 0, time.UTC)))
	require.NoError(t, a.AppendRow(int32(4), mapping.NewTime(45_296_789_012)))
	require.NoError(t, a.AppendRow(int32(5), time.Date(2024, time.April, 5, 12, 34, 56, 789012000, time.FixedZone("", 19800))))
	require.NoError(t, a.Flush())

	rows, err := db.QueryContext(context.Background(), `SELECT time::VARCHAR FROM test ORDER BY id`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)

	var got []string
	for rows.Next() {
		var r string
		require.NoError(t, rows.Scan(&r))
		got = append(got, r)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, want, got)
}

func TestAppenderNullTimestampTZ(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (ts TIMESTAMPTZ)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *time.Time.
	var nilTime *time.Time
	require.NoError(t, a.AppendRow(nilTime))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT ts FROM test`)

	var r *time.Time
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderNullDate(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (d DATE)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *time.Time.
	var nilTime *time.Time
	require.NoError(t, a.AppendRow(nilTime))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT d FROM test`)

	var r *time.Time
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderNullTime(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (t TIME)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *time.Time.
	var nilTime *time.Time
	require.NoError(t, a.AppendRow(nilTime))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT t FROM test`)

	var r *time.Time
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderNullTimeTZ(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (t TIMETZ)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *time.Time.
	var nilTime *time.Time
	require.NoError(t, a.AppendRow(nilTime))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT t FROM test`)

	var r *time.Time
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderNullInterval(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (i INTERVAL)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *Interval.
	var nilInterval *Interval
	require.NoError(t, a.AppendRow(nilInterval))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT i FROM test`)

	var r *Interval
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderNullHugeInt(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (h HUGEINT)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *big.Int.
	var nilBigInt *big.Int
	require.NoError(t, a.AppendRow(nilBigInt))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT h FROM test`)

	var r *big.Int
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderNullUHugeInt(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (h UHUGEINT)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *big.Int.
	var nilBigInt *big.Int
	require.NoError(t, a.AppendRow(nilBigInt))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT h FROM test`)

	var r *big.Int
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderNullBigNum(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (b BIGNUM)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *big.Int.
	var nilBigInt *big.Int
	require.NoError(t, a.AppendRow(nilBigInt))
	require.NoError(t, a.Flush())

	// Verify results.
	res := db.QueryRowContext(context.Background(), `SELECT b FROM test`)

	var r *big.Int
	require.NoError(t, res.Scan(&r))
	require.Nil(t, r)
}

func TestAppenderTimeTZ(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (time TIMETZ)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Test a location east of GMT (Asia/Shanghai is UTC+8).
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)

	ts := time.Date(1996, time.July, 23, 11, 42, 23, 123000, loc)
	require.NoError(t, a.AppendRow(ts))
	require.NoError(t, a.Flush())

	// Verify results: TIMETZ preserves the time and timezone offset.
	res := db.QueryRowContext(context.Background(), `SELECT time FROM test`)

	var r time.Time
	require.NoError(t, res.Scan(&r))
	expected := time.Date(1, time.January, 1, 11, 42, 23, 123000, time.FixedZone("", 8*3600))
	require.Equal(t, expected, r)

	// Reset and test a location west of GMT (America/Los_Angeles is UTC-7 in July).
	_, err = db.Exec(`DELETE FROM test`)
	require.NoError(t, err)

	loc, err = time.LoadLocation("America/Los_Angeles")
	require.NoError(t, err)

	ts = time.Date(1996, time.July, 23, 11, 42, 23, 123000, loc)
	require.NoError(t, a.AppendRow(ts))
	require.NoError(t, a.Flush())

	// Verify results: TIMETZ preserves the time and timezone offset.
	res = db.QueryRowContext(context.Background(), `SELECT time FROM test`)

	require.NoError(t, res.Scan(&r))
	expected = time.Date(1, time.January, 1, 11, 42, 23, 123000, time.FixedZone("", -7*3600))
	require.Equal(t, expected, r)
}

func TestAppenderBit(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (data BIT)`)
	defer cleanupAppender(t, c, db, conn, a)

	expected := []string{
		"10101",
		"11110000",
		"1",
		"111100001100110011",
		"00000000000000000000000010110101",
	}
	for _, bits := range expected {
		bitVal, err := NewBitFromString(bits)
		require.NoError(t, err)
		require.NoError(t, a.AppendRow(bitVal))
	}

	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT data FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var b *Bit
		require.NoError(t, res.Scan(&b))
		require.NotNil(t, b)
		require.Equal(t, expected[i], b.String())
		i++
	}
	require.Equal(t, len(expected), i)
}

func TestAppenderEmptyBit(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (b BIT)`)
	defer cleanupAppender(t, c, db, conn, a)

	require.ErrorContains(t, a.AppendRow(Bit{}), "empty bit string")

	// Also test the bind path.
	_, err := db.Exec(`INSERT INTO test VALUES (?)`, Bit{})
	require.ErrorContains(t, err, "empty bit string")
}

func TestAppenderNullBit(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (b BIT)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Append a nil *Bit.
	var nilBit *Bit
	require.NoError(t, a.AppendRow(nilBit))

	// Append a non-nil Bit.
	nonNilBit, err := NewBitFromString("10101")
	require.NoError(t, err)
	require.NoError(t, a.AppendRow(nonNilBit))

	// Append a non-nil *Bit.
	require.NoError(t, a.AppendRow(&nonNilBit))

	require.NoError(t, a.Flush())

	// Verify results.
	rows, err := db.QueryContext(context.Background(), `SELECT b FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)

	require.True(t, rows.Next())
	var r *Bit
	require.NoError(t, rows.Scan(&r))
	require.Nil(t, r)

	require.True(t, rows.Next())
	require.NoError(t, rows.Scan(&r))
	require.Equal(t, &nonNilBit, r)

	require.True(t, rows.Next())
	require.NoError(t, rows.Scan(&r))
	require.Equal(t, &nonNilBit, r)
}

func TestAppenderBlob(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (data BLOB)`)
	defer cleanupAppender(t, c, db, conn, a)

	data := []byte{0x01, 0x02, 0x00, 0x03, 0x04}
	require.NoError(t, a.AppendRow(data))

	// Treat []uint8 the same as []byte.
	uint8Slice := []uint8{0x01, 0x02, 0x00, 0x03, 0x04}
	require.NoError(t, a.AppendRow(uint8Slice))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT data FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var b []byte
		require.NoError(t, res.Scan(&b))
		require.Equal(t, data, b)
		i++
	}
	require.Equal(t, 2, i)
}

func TestAppenderInvalidUTF8(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (s VARCHAR, l VARCHAR[], b BLOB)`)
	defer cleanupAppender(t, c, db, conn, a)

	// DuckDB would store each invalid VARCHAR as NULL.
	require.ErrorIs(t, a.AppendRow("\xff", []string{"ok"}, []byte{0xff}), errInvalidUTF8)
	require.ErrorIs(t, a.AppendRow([]byte("caf\xc3"), []string{"ok"}, []byte{0xff}), errInvalidUTF8)
	require.ErrorIs(t, a.AppendRow("ok", []string{"ok", "\xa9"}, []byte{0xff}), errInvalidUTF8)

	// The rejected rows leave no NULL behind, and BLOB bytes are not checked.
	require.NoError(t, a.AppendRow("café", []string{"ok", "é"}, []byte{0xff}))
	require.NoError(t, a.Flush())

	var s string
	var l []any
	var b []byte
	require.NoError(t, db.QueryRow(`SELECT s, l, b FROM test`).Scan(&s, &l, &b))
	require.Equal(t, "café", s)
	require.Equal(t, []any{"ok", "é"}, l)
	require.Equal(t, []byte{0xff}, b)

	var count int
	require.NoError(t, db.QueryRow(`SELECT count(*) FROM test`).Scan(&count))
	require.Equal(t, 1, count)
}

func TestAppenderBlobTinyInt(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
	CREATE TABLE test (
		data UTINYINT[]
	)`)
	defer cleanupAppender(t, c, db, conn, a)

	require.NoError(t, a.AppendRow(nil))

	// We treat the byte slice as a list, as that's the type we set when creating the appender.
	require.NoError(t, a.AppendRow([]byte{0x01, 0x02, 0x03, 0x04}))
	require.NoError(t, a.AppendRow([]byte{0x01, 0x00, 0x03, 0x04, 0x01, 0x00, 0x03, 0x04, 0x01, 0x00, 0x03, 0x04, 0x01, 0x00, 0x03, 0x04}))
	require.NoError(t, a.AppendRow([]byte{}))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT CASE WHEN data IS NULL THEN 'NULL' ELSE data::VARCHAR END FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	expected := []string{
		"NULL",
		"[1, 2, 3, 4]",
		"[1, 0, 3, 4, 1, 0, 3, 4, 1, 0, 3, 4, 1, 0, 3, 4]",
		"[]",
	}

	i := 0
	for res.Next() {
		var str string
		require.NoError(t, res.Scan(&str))
		require.Equal(t, expected[i], str)
		i++
	}
	require.Equal(t, 4, i)
}

func TestAppenderUint8SliceTinyInt(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
	CREATE TABLE test (
		data UTINYINT[]
	)`)
	defer cleanupAppender(t, c, db, conn, a)

	require.NoError(t, a.AppendRow(nil))
	require.NoError(t, a.AppendRow([]uint8{0x01, 0x00, 0x03, 0x04, 8, 9, 7, 6, 5, 4, 3, 2, 1, 0}))
	require.NoError(t, a.AppendRow([]uint8{}))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT CASE WHEN data IS NULL THEN 'NULL' ELSE data::VARCHAR END FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	expected := []string{
		"NULL",
		"[1, 0, 3, 4, 8, 9, 7, 6, 5, 4, 3, 2, 1, 0]",
		"[]",
	}

	i := 0
	for res.Next() {
		var str string
		require.NoError(t, res.Scan(&str))
		require.Equal(t, expected[i], str)
		i++
	}
	require.Equal(t, 3, i)
}

func TestAppenderDecimal(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
	CREATE TABLE test (
		data DECIMAL(4,3)
	)`)
	defer cleanupAppender(t, c, db, conn, a)

	require.NoError(t, a.AppendRow(nil))
	require.NoError(t, a.AppendRow(Decimal{Width: uint8(4), Value: big.NewInt(1), Scale: 3}))
	require.NoError(t, a.AppendRow(Decimal{Width: uint8(4), Value: big.NewInt(2), Scale: 3}))
	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT CASE WHEN data IS NULL THEN 'NULL' ELSE data::VARCHAR END FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	expected := []string{
		"NULL",
		"0.001",
		"0.002",
	}

	i := 0
	for res.Next() {
		var str string
		require.NoError(t, res.Scan(&str))
		require.Equal(t, expected[i], str)
		i++
	}
	require.Equal(t, 3, i)
}

func TestAppenderDecimalScale(t *testing.T) {
	for _, appenderType := range appenderTypes {
		t.Run(appenderType, func(t *testing.T) {
			c, db, conn, a := prepareAppender(t, appenderType, `
				CREATE TABLE test (d4 DECIMAL(4,2), d9 DECIMAL(9,2), d18 DECIMAL(18,2), d38 DECIMAL(38,2))`)
			defer cleanupAppender(t, c, db, conn, a)

			// 99.995 rounds to 100.00 and no longer fits the first column.
			overflow := Decimal{Width: 5, Scale: 3, Value: big.NewInt(99995)}
			require.ErrorIs(t, a.AppendRow(overflow, nil, nil, nil), errDecimalValueExceedsWidth)

			for _, tc := range []struct {
				amount Decimal
				want   string
			}{
				{Decimal{Width: 4, Scale: 1, Value: big.NewInt(45)}, "4.50"},
				{Decimal{Width: 4, Scale: 3, Value: big.NewInt(4560)}, "4.56"},
				{Decimal{Width: 4, Scale: 3, Value: big.NewInt(4555)}, "4.56"},
				{Decimal{Width: 4, Scale: 3, Value: big.NewInt(-4555)}, "-4.56"},
				{Decimal{Width: 4, Scale: 3, Value: big.NewInt(-4554)}, "-4.55"},
			} {
				original := new(big.Int).Set(tc.amount.Value)
				require.NoError(t, a.AppendRow(tc.amount, tc.amount, tc.amount, tc.amount))
				require.NoError(t, a.Flush())

				var got [4]string
				err := db.QueryRow(`SELECT d4::VARCHAR, d9::VARCHAR, d18::VARCHAR, d38::VARCHAR
					FROM test ORDER BY rowid DESC LIMIT 1`).Scan(&got[0], &got[1], &got[2], &got[3])
				require.NoError(t, err)
				for _, amount := range got {
					require.Equal(t, tc.want, amount)
				}
				require.Zero(t, original.Cmp(tc.amount.Value))
			}
		})
	}
}

func TestAppenderDecimalRejectsHugeInt(t *testing.T) {
	for _, width := range []uint8{4, 9, 18, 19, 38} {
		t.Run(fmt.Sprintf("width_%d", width), func(t *testing.T) {
			c, db, conn, a := prepareAppender(t, appenderTypeDefault,
				fmt.Sprintf(`CREATE TABLE test (id INTEGER, value DECIMAL(%d,2))`, width))
			defer cleanupAppender(t, c, db, conn, a)

			for _, value := range []any{
				HugeInt{Lower: 5},
				&HugeInt{Lower: 5},
				UHugeInt{Lower: 5},
				&UHugeInt{Lower: 5},
				HugeInt{Upper: math.MinInt64},
				HugeInt{Lower: math.MaxUint64, Upper: math.MaxInt64},
				UHugeInt{Lower: math.MaxUint64, Upper: math.MaxUint64},
			} {
				require.ErrorContains(t, a.AppendRow(-1, value), "cannot cast")
			}

			// Failed appends must leave no rows behind, and typed nil pointers still write NULL.
			require.NoError(t, a.AppendRow(0, Decimal{Width: width, Scale: 2, Value: big.NewInt(123)}))
			require.NoError(t, a.AppendRow(1, (*HugeInt)(nil)))
			require.NoError(t, a.AppendRow(2, (*UHugeInt)(nil)))
			require.NoError(t, a.Flush())

			rows, err := db.Query(`SELECT id, value::VARCHAR FROM test ORDER BY id`)
			require.NoError(t, err)
			defer closeRowsWrapper(t, rows)
			for id, want := range []any{"1.23", nil, nil} {
				require.True(t, rows.Next())
				var gotID int
				var got any
				require.NoError(t, rows.Scan(&gotID, &got))
				require.Equal(t, id, gotID)
				require.Equal(t, want, got)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
	}
}

func TestAppenderStrings(t *testing.T) {
	for _, appenderType := range appenderTypes {
		func() {
			c, db, conn, a := prepareAppender(t, appenderType, `
	CREATE TABLE test (str VARCHAR)`)
			defer cleanupAppender(t, c, db, conn, a)

			expected := []string{
				"I am not an inlined string no no",
				"I am",
				"Who wants to be inlined anyways?",
			}

			require.NoError(t, a.AppendRow(expected[0]))
			require.NoError(t, a.AppendRow(expected[1]))
			require.NoError(t, a.AppendRow(expected[2]))
			require.NoError(t, a.Flush())

			// Verify results.
			res, err := db.QueryContext(context.Background(), `SELECT str FROM test`)
			require.NoError(t, err)
			defer closeRowsWrapper(t, res)

			i := 0
			for res.Next() {
				var str string
				require.NoError(t, res.Scan(&str))
				require.Equal(t, expected[i], str)
				i++
			}
			require.Equal(t, 3, i)
		}()
	}
}

func TestAppendToCatalog(t *testing.T) {
	defer func() {
		// For Windows, this must happen after closing the DB, to avoid:
		// "The process cannot access the file because it is being used by another process."
		require.NoError(t, os.Remove("hello_appender.db"))
	}()

	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.Exec(`ATTACH 'hello_appender.db' AS other`)
	require.NoError(t, err)

	_, err = db.Exec(`CREATE TABLE other.test (col BIGINT)`)
	require.NoError(t, err)

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	err = conn.Raw(func(anyConn any) error {
		driverConn := anyConn.(driver.Conn)
		a, innerErr := NewAppender(driverConn, "other", "", "test")
		require.NoError(t, innerErr)

		require.NoError(t, a.AppendRow(42))
		require.NoError(t, a.Flush())
		require.NoError(t, a.Close())
		return nil
	})
	require.NoError(t, err)

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT col FROM other.test ORDER BY col`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var col int64
		require.NoError(t, res.Scan(&col))
		require.Equal(t, int64(42), col)
		i++
	}
	require.Equal(t, 1, i)
}

var jsonInputs = [][]byte{
	[]byte(`{"c1": 42, "l1": [1, 2, 3], "s1": {"a": 101, "b": ["hello", "world"]}, "l2": [{"a": [{"a": [4.2, 7.9]}]}]}`),
	[]byte(`{"c1": null, "l1": [null, 2, null], "s1": {"a": null, "b": ["hello", null]}, "l2": [{"a": [{"a": [null, 7.9]}]}]}`),
	[]byte(`{"c1": null, "l1": null, "s1": {"a": null, "b": null}, "l2": [{"a": [{"a": null}]}]}`),
	[]byte(`{"c1": null, "l1": null, "s1": null, "l2": [{"a": [null, {"a": null}]}]}`),
	[]byte(`{"c1": null, "l1": null, "s1": null, "l2": [{"a": null}]}`),
	[]byte(`{"c1": null, "l1": null, "s1": null, "l2": [null, null]}`),
	[]byte(`{"c1": null, "l1": null, "s1": null, "l2": null}`),
}

var jsonResults = [][]string{
	{"42", "[1 2 3]", "map[a:101 b:[hello world]]", "[map[a:[map[a:[4.2 7.9]]]]]"},
	{"<nil>", "[<nil> 2 <nil>]", "map[a:<nil> b:[hello <nil>]]", "[map[a:[map[a:[<nil> 7.9]]]]]"},
	{"<nil>", "<nil>", "map[a:<nil> b:<nil>]", "[map[a:[map[a:<nil>]]]]"},
	{"<nil>", "<nil>", "<nil>", "[map[a:[<nil> map[a:<nil>]]]]"},
	{"<nil>", "<nil>", "<nil>", "[map[a:<nil>]]"},
	{"<nil>", "<nil>", "<nil>", "[<nil> <nil>]"},
	{"<nil>", "<nil>", "<nil>", "<nil>"},
}

func TestAppenderWithJSON(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `
		CREATE TABLE test (
		    c1 UBIGINT,
			l1 TINYINT[],
			s1 STRUCT(a INTEGER, b VARCHAR[]),
		    l2 STRUCT(a STRUCT(a FLOAT[])[])[]
	  	)`)
	defer cleanupAppender(t, c, db, conn, a)

	for _, jsonInput := range jsonInputs {
		var jsonData map[string]any
		err := json.Unmarshal(jsonInput, &jsonData)
		require.NoError(t, err)
		require.NoError(t, a.AppendRow(jsonData["c1"], jsonData["l1"], jsonData["s1"], jsonData["l2"]))
	}

	require.NoError(t, a.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT * FROM test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	i := 0
	for res.Next() {
		var (
			c1 any
			l1 any
			s1 any
			l2 any
		)
		err := res.Scan(&c1, &l1, &s1, &l2)
		require.NoError(t, err)
		require.Equal(t, jsonResults[i][0], fmt.Sprint(c1))
		require.Equal(t, jsonResults[i][1], fmt.Sprint(l1))
		require.Equal(t, jsonResults[i][2], fmt.Sprint(s1))
		require.Equal(t, jsonResults[i][3], fmt.Sprint(l2))
		i++
	}
	require.Equal(t, len(jsonInputs), i)
}

func TestAppenderUnion(t *testing.T) {
	for _, appenderType := range appenderTypes {
		func() {
			c, db, conn, a := prepareAppender(t, appenderType, `
			CREATE TABLE test (
				i INTEGER,
				u UNION(num INTEGER, str VARCHAR)
			)`)
			defer cleanupAppender(t, c, db, conn, a)

			testCases := []struct {
				name     string
				input    any
				expected any
			}{
				{
					name:     "integer union",
					input:    Union{Tag: "num", Value: int32(42)},
					expected: Union{Tag: "num", Value: int32(42)},
				},
				{
					name:     "string union",
					input:    Union{Tag: "str", Value: "hello union"},
					expected: Union{Tag: "str", Value: "hello union"},
				},
				{
					name:     "plain integer",
					input:    42,
					expected: Union{Tag: "num", Value: int32(42)},
				},
				{
					name:     "plain string",
					input:    "plain",
					expected: Union{Tag: "str", Value: "plain"},
				},
				{
					name:     "nil value",
					input:    nil,
					expected: nil,
				},
			}

			for i, tc := range testCases {
				require.NoError(t, a.AppendRow(i, tc.input))
			}
			require.NoError(t, a.Flush())

			// Verify results.
			res, err := db.QueryContext(context.Background(), `SELECT u FROM test ORDER BY i`)
			require.NoError(t, err)
			defer closeRowsWrapper(t, res)

			i := 0
			for res.Next() {
				var v any
				require.NoError(t, res.Scan(&v))
				require.Equal(t, testCases[i].expected, v, "case: %s", testCases[i].name)
				i++
			}
			require.Equal(t, len(testCases), i)
		}()
	}
}

func TestAppenderAppendDataChunk(t *testing.T) {
	// Ensures that appending multiple data chunks correctly resets the previous chunk.

	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test(id INT, attr UNION(i INT, s VARCHAR))`)
	defer cleanupAppender(t, c, db, conn, a)

	// Add enough rows to overflow several chunks.
	for i := range GetDataChunkCapacity() * 3 {
		require.NoError(t, a.AppendRow(i, Union{Value: "str2", Tag: "s"}))
		require.NoError(t, a.AppendRow(i, nil))
	}
	require.NoError(t, a.Flush())
}

func TestAppenderUpsert(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)

	// Create a table with a PK for UPSERT.
	db := sql.OpenDB(c)
	defer closeDbWrapper(t, db)
	_, err := db.Exec(`
		CREATE TABLE test (
			id INT PRIMARY KEY,
			u UNION(num INT, str VARCHAR)
	)`)
	require.NoError(t, err)

	conn := openDriverConnWrapper(t, c)
	defer closeDriverConnWrapper(t, &conn)

	// Create the types.
	intType, err := NewTypeInfo(TYPE_INTEGER)
	require.NoError(t, err)
	varcharType, err := NewTypeInfo(TYPE_VARCHAR)
	require.NoError(t, err)

	memberTypes := []TypeInfo{intType, varcharType}
	memberNames := []string{"num", "str"}
	unionType, err := NewUnionInfo(memberTypes, memberNames)
	require.NoError(t, err)

	// Create the INSERT query appender.
	query := `INSERT INTO test SELECT col1, col2 FROM appended_data`
	colTypes := []TypeInfo{intType, unionType}
	aInsert := newQueryAppenderWrapper(t, &conn, query, "", colTypes, []string{})

	// Close without appending anything.
	closeAppenderWrapper(t, aInsert)

	// Create again and try to append with mismatching column names.
	aInsert = newQueryAppenderWrapper(t, &conn, query, "", colTypes, []string{"a", "b"})
	require.NoError(t, aInsert.AppendRow(0, Union{Value: "str1", Tag: "str"}))
	require.ErrorContains(t, aInsert.Close(), "Referenced column \"col1\" not found in FROM clause!")

	// Now re-create and test "normally".
	aInsert = newQueryAppenderWrapper(t, &conn, query, "", colTypes, []string{})
	defer closeAppenderWrapper(t, aInsert)

	// Append and insert (flush) two rows.
	require.NoError(t, aInsert.AppendRow(0, Union{Value: "str1", Tag: "str"}))
	require.NoError(t, aInsert.AppendRow(1, Union{Value: 42, Tag: "num"}))
	require.NoError(t, aInsert.Flush())

	// Create another INSERT appender selecting only some columns.
	query = `INSERT INTO test SELECT id + 10, u FROM appended_data`
	colTypes = []TypeInfo{intType, unionType, intType}
	colNames := []string{"id", "u", "other"}
	aInsertOther := newQueryAppenderWrapper(t, &conn, query, "", colTypes, colNames)
	defer closeAppenderWrapper(t, aInsertOther)

	// Append and insert (flush) two rows.
	require.NoError(t, aInsertOther.AppendRow(10, Union{Value: "str10", Tag: "str"}, 101))
	require.NoError(t, aInsertOther.AppendRow(11, Union{Value: 50, Tag: "num"}, 102))
	require.NoError(t, aInsertOther.Flush())

	// Create the UPSERT query appender.
	query = `INSERT INTO test SELECT * FROM my_append_tbl ON CONFLICT DO UPDATE SET u = EXCLUDED.u;`
	colTypes = []TypeInfo{intType, unionType}
	aUpsert := newQueryAppenderWrapper(t, &conn, query, "my_append_tbl", colTypes, []string{})
	defer closeAppenderWrapper(t, aUpsert)

	// Append and upsert (flush) two rows.
	require.NoError(t, aUpsert.AppendRow(2, Union{Value: "str2", Tag: "str"}))
	require.NoError(t, aUpsert.AppendRow(0, Union{Value: 43, Tag: "num"}))
	require.NoError(t, aUpsert.Flush())

	// Verify results.
	res, err := db.QueryContext(context.Background(), `SELECT id, u FROM test ORDER BY id`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, res)

	testCases := []struct {
		id int32
		u  Union
	}{
		{0, Union{Value: int32(43), Tag: "num"}},
		{1, Union{Value: int32(42), Tag: "num"}},
		{2, Union{Value: "str2", Tag: "str"}},
		{20, Union{Value: "str10", Tag: "str"}},
		{21, Union{Value: int32(50), Tag: "num"}},
	}

	i := 0
	for res.Next() {
		var id int32
		var u Union
		require.NoError(t, res.Scan(&id, &u))
		require.Equal(t, testCases[i].id, id)
		require.Equal(t, testCases[i].u, u)
		i++
	}
	require.Equal(t, len(testCases), i)
}

// Regression test for https://github.com/duckdb/duckdb-go/issues/22
func TestAppenderArrayOfNullInterface(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (element VARCHAR[])`)
	defer cleanupAppender(t, c, db, conn, a)

	// The original issue unmarshaled `[null, null]` into []interface{}{nil, nil} and passed it to AppendRow.
	payload := []byte(`[null, null]`)
	rowCount := GetDataChunkCapacity()*20 + 17 // span many chunks

	for i := 1; i <= rowCount; i++ {
		var fields any
		require.NoError(t, json.Unmarshal(payload, &fields))
		require.NoError(t, a.AppendRow(fields))

		// rare flush, like the original report
		if i%10000 == 0 {
			require.NoError(t, a.Flush())
		}
	}

	require.NoError(t, a.Flush())

	var count int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM test`).Scan(&count))
	require.Equal(t, rowCount, count)

	var arr []any
	require.NoError(t, db.QueryRow(`SELECT element FROM test LIMIT 1`).Scan(&arr))
	require.Len(t, arr, 2)
	require.Nil(t, arr[0])
	require.Nil(t, arr[1])
}

func TestAppenderInterrupt(t *testing.T) {
	for i := range 2 {
		func() {
			c := newConnectorWrapper(t, ``, nil)
			defer closeConnectorWrapper(t, c)

			// Create a table with a PK for UPSERT.
			db := sql.OpenDB(c)
			defer closeDbWrapper(t, db)
			_, err := db.Exec(`
				CREATE TABLE test (
					id INT PRIMARY KEY
			)`)
			require.NoError(t, err)

			conn := openDriverConnWrapper(t, c)
			defer closeDriverConnWrapper(t, &conn)

			// Create the types.
			intType, err := NewTypeInfo(TYPE_INTEGER)
			require.NoError(t, err)

			// Create the appender.
			query := `INSERT INTO test SELECT col1 FROM appended_data WHERE col1 = (SELECT SUM(range) FROM range(100_000_000_000) t(range))`
			colTypes := []TypeInfo{intType}
			a := newQueryAppenderWrapper(t, &conn, query, "", colTypes, []string{})

			// Insert a row.
			require.NoError(t, a.AppendRow(0))

			if i == 0 {
				// Long-running flush.
				ctx, cancel := context.WithCancel(context.Background())
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					err = a.FlushWithCancel(ctx)
					require.ErrorContains(t, err, "Interrupted!")
				}()

				// Interrupt it.
				time.Sleep(100 * time.Millisecond)
				go func() {
					cancel()
				}()
				wg.Wait()

				err = a.Clear()
				require.NoError(t, err)
				go func() {
					err = a.CloseWithCancel(ctx)
					require.NoError(t, err)
				}()

				// Interrupt it.
				time.Sleep(100 * time.Millisecond)
				go func() {
					cancel()
				}()
			} else {
				// Long-running close.
				ctx, cancel := context.WithCancel(context.Background())
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					err = a.CloseWithCancel(ctx)
					require.ErrorContains(t, err, "Interrupted!")
				}()

				// Interrupt it.
				time.Sleep(100 * time.Millisecond)
				go func() {
					cancel()
				}()
				wg.Wait()
			}
		}()
	}
}

func TestAppenderWithColumnsBasic(t *testing.T) {
	c, db, conn, a := prepareAppenderWithColumns(t, `
        CREATE TABLE test (
            id INTEGER,
            col_a INTEGER,
            col_b VARCHAR,
            col_c DOUBLE
        );`, []string{"col_b", "id"})
	defer cleanupAppender(t, c, db, conn, a)

	// Append rows according to columns slice: (col_b, id)
	require.NoError(t, a.AppendRow("hello", 123))
	require.NoError(t, a.AppendRow(nil, 456))
	require.NoError(t, a.AppendRow("only-b", nil))
	require.NoError(t, a.Flush())

	// Verify: non-selected columns (col_a, col_c) should be NULL
	rows, err := db.Query("SELECT id, col_a, col_b, col_c FROM test ORDER BY id NULLS LAST, col_b NULLS LAST")
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)

	type Result struct {
		id sql.NullInt64
		a  sql.NullInt64
		b  sql.NullString
		c  sql.NullFloat64
	}
	var got []Result
	for rows.Next() {
		var r Result
		require.NoError(t, rows.Scan(&r.id, &r.a, &r.b, &r.c))
		got = append(got, r)
	}
	require.Len(t, got, 3)

	// Row with id=123, col_b="hello"
	require.Equal(t, int64(123), got[0].id.Int64)
	require.Equal(t, "hello", got[0].b.String)
	require.False(t, got[0].a.Valid)
	require.False(t, got[0].c.Valid)

	// Row with id=456, col_b=NULL
	require.Equal(t, int64(456), got[1].id.Int64)
	require.False(t, got[1].b.Valid)
	require.False(t, got[1].a.Valid)
	require.False(t, got[1].c.Valid)

	// Row with id=NULL, col_b="only-b"
	require.False(t, got[2].id.Valid)
	require.Equal(t, "only-b", got[2].b.String)
	require.False(t, got[2].a.Valid)
	require.False(t, got[2].c.Valid)
}

func TestAppenderWithColumnsArgCountMismatch(t *testing.T) {
	c, db, conn, a := prepareAppenderWithColumns(t, `CREATE TABLE test (id INTEGER, col_b VARCHAR)`, []string{"col_b", "id"})
	defer cleanupAppender(t, c, db, conn, a)

	err := a.AppendRow("only-one-arg")
	require.Error(t, err)
}

func TestNewAppenderWithColumnsInvalidColumn(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	db := sql.OpenDB(c)
	createTable(t, db, `CREATE TABLE test (id INTEGER, col_b VARCHAR)`)
	conn := openDriverConnWrapper(t, c)
	defer func() { cleanupDb(t, c, db, conn) }()

	_, err := NewAppenderWithColumns(conn, "", "", "test", []string{"does_not_exist"})
	require.Error(t, err)
}

func TestNewAppenderWithColumnsEmptyColumns(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	db := sql.OpenDB(c)
	createTable(t, db, `CREATE TABLE test (id INTEGER, col_b VARCHAR)`)
	conn := openDriverConnWrapper(t, c)
	defer func() { cleanupDb(t, c, db, conn) }()

	_, err := NewAppenderWithColumns(conn, "", "", "test", []string{})
	require.EqualError(t, err, `invalid input: expected non-empty array, got empty array (table: "test")`)

	// Empty columns must still be rejected before validating the connection or target.
	_, err = NewAppenderWithColumns(nil, "warehouse", "report.ing", `event"s`, nil)
	require.EqualError(t, err, `invalid input: expected non-empty array, got empty array (catalog: "warehouse", schema: "report.ing", table: "event\"s")`)
	require.NotErrorIs(t, err, errInvalidCon)
}

func TestNewAppenderWithColumnsDuplicateColumns(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	db := sql.OpenDB(c)
	createTable(t, db, `CREATE TABLE test (id INTEGER, col_b VARCHAR)`)
	conn := openDriverConnWrapper(t, c)
	defer func() { cleanupDb(t, c, db, conn) }()
	_, err := NewAppenderWithColumns(conn, "", "", "test", []string{"col_b", "col_b"})
	require.Error(t, err)
}

func TestNewAppenderWithColumnsSubsetGreaterThanTable(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	db := sql.OpenDB(c)
	createTable(t, db, `CREATE TABLE test (id INTEGER, col_b VARCHAR)`)
	conn := openDriverConnWrapper(t, c)
	defer func() { cleanupDb(t, c, db, conn) }()
	_, err := NewAppenderWithColumns(conn, "", "", "test", []string{"col_b", "id", "does_not_exist"})
	require.Error(t, err)
}

func TestEmbeddedNulls(t *testing.T) {
	type testCase struct {
		name     string
		input    string
		expected string
	}
	// Test cases with embedded null bytes, escape sequences, and control characters.
	testCases := []testCase{
		{
			name:     "UTF-16LE encoded 'Name'",
			input:    "N\x00a\x00m\x00e\x00",
			expected: "N\x00a\x00m\x00e\x00",
		},
		{
			name:     "Text with null in middle",
			input:    "Hello\x00World",
			expected: "Hello\x00World",
		},
		{
			name:     "Null followed by important data",
			input:    "A\x00BCDEFG",
			expected: "A\x00BCDEFG",
		},
		{
			name:     "ESC + null byte in name (Hey Ga\\x1b\\x0081lle)",
			input:    "Hey Ga\x1b\x0081lle",
			expected: "Hey Ga\x1b\x0081lle",
		},
		{
			name:     "ESC control char only (no null)",
			input:    "Hey Ga\x1belle",
			expected: "Hey Ga\x1belle",
		},
		{
			name:     "Multiple control chars with nulls",
			input:    "Hello\x1b\x00World\x07\x00Test",
			expected: "Hello\x1b\x00World\x07\x00Test",
		},
		{
			name:     "Name with accented char as broken encoding (Ga\\xc3\\xab\\x00lle)",
			input:    "Ga\xc3\xab\x00lle",
			expected: "Ga\xc3\xab\x00lle",
		},
		{
			name:     "Null between ANSI escape sequences",
			input:    "\x1b[31m\x00Red\x1b[0m",
			expected: "\x1b[31m\x00Red\x1b[0m",
		},
	}

	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (id INTEGER, text_value VARCHAR)`)
	defer cleanupAppender(t, c, db, conn, a)

	// Method 1: Appender API

	for i, tc := range testCases {
		id := i + 1
		err := a.AppendRow(driver.Value(id), driver.Value(tc.input))
		require.NoError(t, err)
		require.NoError(t, a.Flush())

		var retrieved string
		err = db.QueryRow("SELECT text_value FROM test WHERE id = ?", id).Scan(&retrieved)
		require.NoError(t, err)
		require.Equal(t, tc.expected, retrieved)
	}

	// Method 2: Parameterized queries (db.Exec with ?)

	_, err := db.Exec("CREATE TABLE test_parameterized (id INTEGER PRIMARY KEY, text_value VARCHAR)")
	require.NoError(t, err)

	for i, tc := range testCases {
		id := i + 1
		_, err = db.Exec("INSERT INTO test_parameterized (id, text_value) VALUES (?, ?)", id, tc.input)
		require.NoError(t, err)

		var retrieved string
		err = db.QueryRow("SELECT text_value FROM test_parameterized WHERE id = ?", id).Scan(&retrieved)
		require.NoError(t, err)
		require.Equal(t, tc.expected, retrieved)
	}
}

func BenchmarkAppenderNested(b *testing.B) {
	c, db, conn, a := prepareAppender(b, appenderTypeDefault, createNestedDataTableSQL)
	defer cleanupAppender(b, c, db, conn, a)

	const rowCount = 600
	rowsToAppend := prepareNestedData(rowCount)

	b.ResetTimer()
	for b.Loop() {
		appendNestedData(b, a, rowsToAppend)
	}
	b.StopTimer()
}

const createNestedDataTableSQL = `
	CREATE TABLE test (
		id BIGINT,
		string_list VARCHAR[],
		int_list INT[],
		nested_int_list INT[][],
		triple_nested_int_list INT[][][],
		simple_struct STRUCT(a INT, B VARCHAR),
		wrapped_struct STRUCT(N VARCHAR, M STRUCT(a INT, B VARCHAR)),
		double_wrapped_struct STRUCT(
			X VARCHAR,
			Y STRUCT(
				N VARCHAR,
				M STRUCT(
					a INT,
					B VARCHAR
				)
			)
		),
		struct_list STRUCT(a INT, B VARCHAR)[],
		struct_with_list STRUCT(L INT[]),
		mix STRUCT(
			A STRUCT(L VARCHAR[]),
			B STRUCT(L INT[])[],
			C STRUCT(L MAP(VARCHAR, INT))
		),
		mix_list STRUCT(
			A STRUCT(L VARCHAR[]),
			B STRUCT(L INT[])[],
			C STRUCT(L MAP(VARCHAR, INT))
		)[]
	)
`

func prepareNestedData(rowCount int) []nestedDataRow {
	ms := mixedStruct{
		A: struct {
			L []string
		}{
			[]string{"a", "b", "c"},
		},
		B: []struct {
			L []int32
		}{
			{[]int32{1, 2, 3}},
		},
		C: struct {
			L OrderedMap
		}{L: OrderedMap{[]any{"foo", "bar"}, []any{int32(1), int32(2)}}},
	}

	rowsToAppend := make([]nestedDataRow, rowCount)
	for i := range rowCount {
		rowsToAppend[i].ID = int64(i)
		rowsToAppend[i].stringList = []string{"a", "b", "c"}
		rowsToAppend[i].intList = []int32{1, 2, 3}
		rowsToAppend[i].nestedIntList = [][]int32{{1, 2, 3}, {4, 5, 6}}
		rowsToAppend[i].tripleNestedIntList = [][][]int32{
			{{1, 2, 3}, {4, 5, 6}},
			{{7, 8, 9}, {10, 11, 12}},
		}
		rowsToAppend[i].simpleStruct = simpleStruct{A: 1, B: "foo"}
		rowsToAppend[i].wrappedStruct = wrappedStruct{"wrapped", simpleStruct{1, "foo"}}
		rowsToAppend[i].doubleWrappedStruct = doubleWrappedStruct{
			"so much nesting",
			wrappedStruct{
				"wrapped",
				simpleStruct{1, "foo"},
			},
		}
		rowsToAppend[i].structList = []simpleStruct{{1, "a"}, {2, "b"}, {3, "c"}}
		rowsToAppend[i].structWithList.L = []int32{6, 7, 8}
		rowsToAppend[i].mix = ms
		rowsToAppend[i].mixList = []mixedStruct{ms, ms}
	}

	return rowsToAppend
}

func appendNestedData[T require.TestingT](t T, a *Appender, rowsToAppend []nestedDataRow) {
	for _, row := range rowsToAppend {
		require.NoError(t, a.AppendRow(
			row.ID,
			row.stringList,
			row.intList,
			row.nestedIntList,
			row.tripleNestedIntList,
			row.simpleStruct,
			row.wrappedStruct,
			row.doubleWrappedStruct,
			row.structList,
			row.structWithList,
			row.mix,
			row.mixList))
	}
	require.NoError(t, a.Flush())
}

func TestAppenderMapConversion(t *testing.T) {
	c, db, conn, a := prepareAppender(t, appenderTypeDefault, `CREATE TABLE test (id INTEGER, data MAP(VARCHAR, INTEGER))`)
	defer cleanupAppender(t, c, db, conn, a)

	// Test appending a Go Map (should convert to OrderedMap)
	testMap := Map{
		"first":  int32(1),
		"second": int32(2),
		"third":  int32(3),
	}

	require.NoError(t, a.AppendRow(1, testMap))
	require.NoError(t, a.Flush())

	// Verify the data was appended correctly
	var id int
	var result OrderedMap
	err := db.QueryRow(`SELECT id, data FROM test WHERE id = 1`).Scan(&id, &result)
	require.NoError(t, err)
	require.Equal(t, 1, id)
	require.Equal(t, 3, result.Len())

	// Verify all keys and values are present
	keys := result.Keys()
	values := result.Values()
	resultMap := make(map[any]any)
	for i, key := range keys {
		resultMap[key] = values[i]
	}
	require.Equal(t, testMap, Map(resultMap))
}
