//go:build duckdb_arrow

package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/memory/mallocator"
	"github.com/stretchr/testify/require"
)

func TestArrow(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE foo(bar VARCHAR, baz INTEGER)`)
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	t.Run("select series", func(t *testing.T) {
		c := newConnectorWrapper(t, ``, nil)
		defer closeConnectorWrapper(t, c)

		innerConn := openDriverConnWrapper(t, c)
		defer closeDriverConnWrapper(t, &innerConn)

		ar, err := NewArrowFromConn(innerConn)
		require.NoError(t, err)

		rdr, err := ar.QueryContext(context.Background(), `SELECT * FROM generate_series(1, 10)`)
		require.NoError(t, err)
		defer rdr.Release()

		for rdr.Next() {
			rec := rdr.RecordBatch()
			require.Equal(t, int64(10), rec.NumRows())
			require.NoError(t, err)
		}
		require.NoError(t, rdr.Err())
	})

	t.Run("select long series", func(t *testing.T) {
		c := newConnectorWrapper(t, ``, nil)
		defer closeConnectorWrapper(t, c)

		innerConn := openDriverConnWrapper(t, c)
		defer closeDriverConnWrapper(t, &innerConn)

		ar, err := NewArrowFromConn(innerConn)
		require.NoError(t, err)

		rdr, err := ar.QueryContext(context.Background(), `SELECT * FROM generate_series(1, 10000)`)
		require.NoError(t, err)
		defer rdr.Release()

		var totalRows int64
		for rdr.Next() {
			rec := rdr.RecordBatch()
			totalRows += rec.NumRows()
		}
		require.Equal(t, int64(10000), totalRows)
		require.NoError(t, rdr.Err())
	})

	t.Run("query table and filter results", func(t *testing.T) {
		err := conn.Raw(func(driverConn any) error {
			innerConn, ok := driverConn.(driver.Conn)
			require.True(t, ok)

			ar, err := NewArrowFromConn(innerConn)
			require.NoError(t, err)

			_, err = db.ExecContext(context.Background(), `INSERT INTO foo (bar, baz) VALUES ('lala', 2), ('dada', 3)`)
			require.NoError(t, err)

			reader, err := ar.QueryContext(context.Background(), `SELECT bar, baz FROM foo WHERE baz > ?`, 1)
			require.NoError(t, err)
			defer reader.Release()

			for reader.Next() {
				rec := reader.RecordBatch()
				require.Equal(t, int64(2), rec.NumRows())
				require.Equal(t, "lala", rec.Column(0).ValueStr(0))
				require.Equal(t, "dada", rec.Column(0).ValueStr(1))
			}
			require.NoError(t, reader.Err())
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("query table with named args", func(t *testing.T) {
		c := newConnectorWrapper(t, ``, nil)
		defer closeConnectorWrapper(t, c)

		innerConn := openDriverConnWrapper(t, c)
		defer closeDriverConnWrapper(t, &innerConn)

		ar, err := NewArrowFromConn(innerConn)
		require.NoError(t, err)

		query := `SELECT i FROM (VALUES (1), (2), (3)) t(i) WHERE i > $threshold ORDER BY i`
		reader, err := ar.QueryContext(context.Background(), query, sql.Named("threshold", 1))
		require.NoError(t, err)
		defer reader.Release()

		var values []string
		for reader.Next() {
			rec := reader.RecordBatch()
			col := rec.Column(0)
			for i := 0; i < col.Len(); i++ {
				values = append(values, col.ValueStr(i))
			}
		}
		require.NoError(t, reader.Err())
		require.Equal(t, []string{"2", "3"}, values)
	})

	t.Run("query error", func(t *testing.T) {
		err := conn.Raw(func(driverConn any) error {
			innerConn, ok := driverConn.(driver.Conn)
			require.True(t, ok)

			ar, err := NewArrowFromConn(innerConn)
			require.NoError(t, err)

			_, err = ar.QueryContext(context.Background(), `SELECT bar`)
			require.Error(t, err)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("register arrow stream", func(t *testing.T) {
		err := conn.Raw(func(driverConn any) error {
			innerConn, ok := driverConn.(driver.Conn)
			require.True(t, ok)

			ar, err := NewArrowFromConn(innerConn)
			require.NoError(t, err)

			// DuckDB retains pointers to the exported buffers, so they must live in C memory.
			pool := mallocator.NewMallocator()
			defer pool.AssertSize(t, 0)

			schema := arrow.NewSchema(
				[]arrow.Field{
					{Name: "f1_i32", Type: arrow.PrimitiveTypes.Int32},
					{Name: "f2_f64", Type: arrow.PrimitiveTypes.Float64},
					{Name: "f3_str", Type: arrow.BinaryTypes.String},
				},
				nil,
			)

			b := array.NewRecordBuilder(pool, schema)
			defer b.Release()

			b.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3, 4, 5, 6}, nil)
			b.Field(0).(*array.Int32Builder).AppendValues([]int32{7, 8, 9, 10}, []bool{true, true, false, true})
			b.Field(1).(*array.Float64Builder).AppendValues([]float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, nil)
			b.Field(2).(*array.StringBuilder).AppendValues([]string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}, nil)

			rec1 := b.NewRecordBatch()
			defer rec1.Release()

			b.Field(0).(*array.Int32Builder).AppendValues([]int32{11, 12, 13, 14, 15, 16, 17, 18, 19, 20}, nil)
			b.Field(1).(*array.Float64Builder).AppendValues([]float64{11, 12, 13, 14, 15, 16, 17, 18, 19, 20}, nil)
			b.Field(2).(*array.StringBuilder).AppendValues([]string{"k", "l", "m", "n", "o", "p", "q", "r", "s", "t"}, nil)

			rec2 := b.NewRecordBatch()
			defer rec2.Release()

			tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec1, rec2})
			defer tbl.Release()

			tr := array.NewTableReader(tbl, 5)
			defer tr.Release()

			ctx := context.Background()
			_, err = db.ExecContext(ctx, `CREATE TABLE conflicting (i INT, f DOUBLE, s VARCHAR)`)
			require.NoError(t, err)

			release, err := ar.RegisterView(tr, "conflicting")
			require.Nil(t, release)
			require.Error(t, err)

			release, err = ar.RegisterView(tr, "arrow_table")
			require.NoError(t, err)
			require.NotNil(t, release)
			defer release()

			_, err = db.ExecContext(ctx, `CREATE TABLE dst AS SELECT * FROM arrow_table`)
			require.NoError(t, err)

			// Query the table to verify the data.
			res, err := db.QueryContext(ctx, `SELECT * FROM dst`)
			require.NoError(t, err)
			defer closeRowsWrapper(t, res)

			i := 0
			for res.Next() {
				i++
				var f1 sql.NullInt32
				var f2 float64
				var f3 string
				require.NoError(t, res.Scan(&f1, &f2, &f3))

				if i == 9 {
					require.False(t, f1.Valid)
				} else {
					require.True(t, f1.Valid)
					require.Equal(t, int32(i), f1.Int32)
				}
				require.Equal(t, float64(i), f2)
				require.Equal(t, string(rune('a'+i-1)), f3)
			}
			require.NoError(t, res.Err())
			require.Equal(t, 20, i)
			return nil
		})
		require.NoError(t, err)
	})

	// Test concurrent reading from an Arrow stream.
	// This test creates a large Arrow stream and reads it concurrently from multiple goroutines.
	// It's not really used test case but it helps to ensure that the Arrow reader can handle concurrent access correctly.
	t.Run("concurrent arrow reader", func(t *testing.T) {
		c := newConnectorWrapper(t, ``, nil)
		defer closeConnectorWrapper(t, c)

		innerConn := openDriverConnWrapper(t, c)
		defer closeDriverConnWrapper(t, &innerConn)

		ar, err := NewArrowFromConn(innerConn)
		require.NoError(t, err)

		rdr, err := ar.QueryContext(t.Context(), `SELECT * FROM generate_series(1, 100000)`)
		require.NoError(t, err)
		defer rdr.Release()

		readCh := make(chan int64)
		wg := sync.WaitGroup{}
		mu := sync.Mutex{} // we use a mutex to synchronize Next and Record calls across goroutines
		wg.Add(10)
		for range 10 {
			go func() {
				defer wg.Done()
				rdr.Retain()
				defer rdr.Release()
				for {
					mu.Lock()
					if !rdr.Next() {
						mu.Unlock()
						return
					}
					if rdr.Err() != nil {
						t.Errorf("Error in goroutine: %v", rdr.Err())
						mu.Unlock()
						return
					}
					rec := rdr.Record()
					select {
					case <-t.Context().Done():
						mu.Unlock()
						return
					case readCh <- rec.NumRows():
					}
					mu.Unlock()
				}
			}()
		}
		var totalRows int64
		stop := make(chan struct{})
		go func() {
			defer close(stop)
			for rows := range readCh {
				totalRows += rows
			}
		}()
		wg.Wait()
		close(readCh)
		<-stop
		require.Equal(t, int64(100000), totalRows)
		require.NoError(t, rdr.Err())

		rdr.Retain()
		require.Equal(t, int64(2), rdr.(*recordReader).refCount)
		rdr.Release()
		require.Equal(t, int64(1), rdr.(*recordReader).refCount)
		rdr.Release()
		require.Equal(t, int64(0), rdr.(*recordReader).refCount)
		rdr.Release()
		require.Equal(t, int64(0), rdr.(*recordReader).refCount)
	})
}

// A query whose result cannot be converted to an Arrow schema must close its rows, so that
// the result, prepared statement, and streaming query scope do not remain on the connection.
func TestArrowQueryContextErrorClosesRows(t *testing.T) {
	// DuckDB's internal TYPE has no Arrow representation, so schema conversion fails.
	const unsupportedQuery = `SELECT CAST(NULL AS TYPE)`

	for _, tc := range []struct {
		name      string
		streaming bool
	}{
		{name: "materialized result"},
		{name: "streaming result", streaming: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newConnectorWrapper(t, ``, nil)
			defer closeConnectorWrapper(t, c)
			innerConn := openDriverConnWrapper(t, c)
			defer closeDriverConnWrapper(t, &innerConn)

			ar, err := NewArrowFromConn(innerConn)
			require.NoError(t, err)

			ctx := t.Context()
			if tc.streaming {
				ctx = WithStreamingResults(ctx)
			}
			_, err = ar.QueryContext(ctx, unsupportedQuery)
			require.ErrorContains(t, err, "failed to create arrow schema")

			// Reusing the connection must not report an open result.
			rdr, err := ar.QueryContext(t.Context(), `SELECT 42::BIGINT`)
			require.NoError(t, err)
			defer rdr.Release()
			require.True(t, rdr.Next())
			require.Equal(t, int64(42), rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
			require.NoError(t, rdr.Err())
		})
	}
}

func TestArrowClosedConn(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	conn := openConnWrapper(t, db, context.Background())
	err := conn.Raw(func(driverConn any) error {
		innerConn, ok := driverConn.(driver.Conn)
		require.True(t, ok)

		ar, err := NewArrowFromConn(innerConn)
		require.NoError(t, err)

		pool := memory.NewGoAllocator()
		schema := arrow.NewSchema(
			[]arrow.Field{
				{Name: "f1", Type: arrow.PrimitiveTypes.Int64},
				{Name: "f2", Type: arrow.BinaryTypes.String},
			},
			nil,
		)

		b := array.NewRecordBuilder(pool, schema)
		defer b.Release()

		b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4, 5}, nil)
		b.Field(1).(*array.StringBuilder).AppendValues([]string{"a", "b", "c", "d", "e"}, nil)

		rec := b.NewRecord()
		defer rec.Release()

		tbl := array.NewTableFromRecords(schema, []arrow.Record{rec})
		defer tbl.Release()

		tr := array.NewTableReader(tbl, 5)
		defer tr.Release()

		closeDriverConnWrapper(t, &innerConn)

		release, err := ar.RegisterView(tr, "arrow_table")
		require.ErrorIs(t, err, errClosedCon)
		require.Nil(t, release)
		return driver.ErrBadConn
	})
	require.Error(t, err)
}

func TestArrowStreaming(t *testing.T) {
	t.Run("streaming query error part-way", func(t *testing.T) {
		c := newConnectorWrapper(t, ``, nil)
		defer closeConnectorWrapper(t, c)

		innerConn := openDriverConnWrapper(t, c)
		defer closeDriverConnWrapper(t, &innerConn)

		ar, err := NewArrowFromConn(innerConn)
		require.NoError(t, err)

		rdr, err := ar.QueryContext(WithStreamingResults(context.Background()), failPartWayQuery)
		require.NoError(t, err)

		var n int64
		for rdr.Next() {
			n += rdr.RecordBatch().NumRows()
		}
		require.ErrorContains(t, rdr.Err(), "boom", "a failed fetch must not look like the end of the result")
		require.Positive(t, n)
		rdr.Release()
		require.ErrorContains(t, rdr.Err(), "boom")
	})

	t.Run("streaming early release runs the rest", func(t *testing.T) {
		c := newConnectorWrapper(t, ``, nil)
		defer closeConnectorWrapper(t, c)

		innerConn := openDriverConnWrapper(t, c)
		defer closeDriverConnWrapper(t, &innerConn)

		ar, err := NewArrowFromConn(innerConn)
		require.NoError(t, err)

		_, err = innerConn.(driver.ExecerContext).ExecContext(context.Background(), `CREATE TABLE ins(i BIGINT)`, nil)
		require.NoError(t, err)
		rdr, err := ar.QueryContext(WithStreamingResults(context.Background()),
			`WITH x AS (INSERT INTO ins SELECT i FROM range(100000) r(i) RETURNING i) SELECT i FROM x`)
		require.NoError(t, err)
		require.True(t, rdr.Next())
		rdr.Release()
		require.NoError(t, rdr.Err())

		rdr, err = ar.QueryContext(context.Background(), `SELECT count(*) FROM ins`)
		require.NoError(t, err)
		defer rdr.Release()
		require.True(t, rdr.Next())
		require.Equal(t, int64(100000), rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	})
}

// Closing the connection and the DB before an Arrow reader of a streaming query must stop
// the interrupter, which would otherwise interrupt the freed connection.
func TestArrowStreamingConnCloseBeforeReader(t *testing.T) {
	patchVar(t, &interruptInterval, 10*time.Millisecond)

	db := openDbWrapper(t, ``)
	c := openConnWrapper(t, db, context.Background())

	ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
	defer cancel()
	var rdr array.RecordReader
	require.NoError(t, c.Raw(func(driverConn any) error {
		ar, err := NewArrowFromConn(driverConn.(driver.Conn))
		require.NoError(t, err)
		rdr, err = ar.QueryContext(ctx, endlessQuery)
		return err
	}))
	require.True(t, rdr.Next())

	require.NoError(t, c.Close())
	require.NoError(t, db.Close())
	cancel()
	time.Sleep(5 * interruptInterval)

	// The reader checks its context before it fetches.
	require.False(t, rdr.Next())
	require.ErrorIs(t, rdr.Err(), context.Canceled)
	rdr.Release()
}

// Commit and Rollback must end the transaction while an Arrow reader of a streaming query is
// still open. The reader then reports that it is not complete.
func TestArrowStreamingReaderOpenAtTxEnd(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("commit=%v", commit), func(t *testing.T) {
			c := newConnectorWrapper(t, ``, nil)
			defer closeConnectorWrapper(t, c)
			innerConn := openDriverConnWrapper(t, c)
			defer closeDriverConnWrapper(t, &innerConn)
			beginTx := func() driver.Tx {
				tx, err := innerConn.(driver.ConnBeginTx).BeginTx(context.Background(), driver.TxOptions{})
				require.NoError(t, err)
				return tx
			}

			tx := beginTx()
			ar, err := NewArrowFromConn(innerConn)
			require.NoError(t, err)
			rdr, err := ar.QueryContext(WithStreamingResults(context.Background()), `SELECT i FROM range(100000) t(i)`)
			require.NoError(t, err)
			defer rdr.Release()
			require.True(t, rdr.Next())

			if commit {
				require.NoError(t, tx.Commit())
			} else {
				require.NoError(t, tx.Rollback())
			}
			require.False(t, rdr.Next())
			require.ErrorIs(t, rdr.Err(), errStreamTxEnded)

			// The transaction has ended, so the connection can begin another.
			require.NoError(t, beginTx().Commit())
		})
	}
}

// A streaming query is complete once its reader reaches the end of the result or a fetch
// fails, and its connection can run other statements before the reader is released.
// Canceling the reader's context must then not interrupt them.
func TestArrowStreamingEndsBeforeRelease(t *testing.T) {
	patchVar(t, &interruptInterval, 10*time.Millisecond)
	const slow = `SELECT sum(hash(i)) FROM range(50000000) t(i)`

	for _, tc := range []struct {
		name, query, err string
	}{
		{name: "eof", query: `SELECT i FROM range(10000) t(i)`},
		{name: "fetch error", query: failPartWayQuery, err: "boom"},
	} {
		for _, inTx := range []bool{false, true} {
			if inTx && tc.err != "" {
				// A failed statement aborts its transaction, so no other statement can run in it.
				continue
			}
			t.Run(fmt.Sprintf("%s/tx=%v", tc.name, inTx), func(t *testing.T) {
				c := newConnectorWrapper(t, ``, nil)
				defer closeConnectorWrapper(t, c)
				innerConn := openDriverConnWrapper(t, c)
				defer closeDriverConnWrapper(t, &innerConn)

				if inTx {
					tx, err := innerConn.(driver.ConnBeginTx).BeginTx(context.Background(), driver.TxOptions{})
					require.NoError(t, err)
					defer func() { require.NoError(t, tx.Rollback()) }()
				}

				ar, err := NewArrowFromConn(innerConn)
				require.NoError(t, err)
				ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
				defer cancel()
				rdr, err := ar.QueryContext(ctx, tc.query)
				require.NoError(t, err)
				defer rdr.Release()
				for rdr.Next() {
				}
				if tc.err == "" {
					require.NoError(t, rdr.Err())
				} else {
					require.ErrorContains(t, rdr.Err(), tc.err)
				}

				errCh := make(chan error, 1)
				go func() {
					_, err := innerConn.(driver.ExecerContext).ExecContext(context.Background(), slow, nil)
					errCh <- err
				}()
				time.Sleep(20 * time.Millisecond)
				cancel()
				require.NoError(t, <-errCh)

				// Releasing the reader reports how the result ended, not the later cancellation.
				rdr.Release()
				if tc.err == "" {
					require.NoError(t, rdr.Err())
				} else {
					require.ErrorContains(t, rdr.Err(), tc.err)
				}
			})
		}
	}
}
