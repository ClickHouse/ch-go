package proto

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requireEqual[T any](t *testing.T, a, b ColumnOf[T]) {
	t.Helper()
	require.Equal(t, a.Rows(), b.Rows(), "rows count should match")
	for i := 0; i < a.Rows(); i++ {
		require.Equalf(t, a.Row(i), b.Row(i), "[%d]", i)
	}
}

func checkWriteColumn(data ColInput) func(*testing.T) {
	return func(t *testing.T) {
		t.Parallel()

		var expect Buffer
		data.EncodeColumn(&expect)

		var (
			got bytes.Buffer
			w   = NewWriter(&got, new(Buffer))
		)
		data.WriteColumn(w)
		_, err := w.Flush()
		require.NoError(t, err)

		require.Equal(t, expect.Buf, got.Bytes())
	}
}

func TestColInfoInput_DecodeResult(t *testing.T) {
	t.Run("custom serialization", func(t *testing.T) {
		var b Buffer
		b.PutString("column")
		b.PutString("String")
		b.PutBool(true)

		var got ColInfoInput
		err := got.DecodeResult(
			b.Reader(),
			FeatureCustomSerialization.Version(),
			Block{Columns: 1},
		)
		require.EqualError(t, err, "column [0] has custom serialization (not supported)")
	})
}

func TestColumnType_Elem(t *testing.T) {
	t.Run("Array", func(t *testing.T) {
		v := ColumnTypeInt16.Array()
		assert.Equal(t, ColumnType("Array(Int16)"), v)
		assert.True(t, v.IsArray())
		assert.Equal(t, ColumnTypeInt16, v.Elem())
	})
	t.Run("Simple", func(t *testing.T) {
		assert.Equal(t, ColumnTypeNone, ColumnTypeFloat32.Elem())
		assert.False(t, ColumnTypeInt32.IsArray())
	})
	t.Run("Conflict", func(t *testing.T) {
		t.Run("Compatible", func(t *testing.T) {
			for _, tt := range []struct {
				A, B ColumnType
			}{
				{}, // blank
				{A: ColumnTypeInt32, B: ColumnTypeInt32},
				{A: ColumnTypeDateTime, B: ColumnTypeDateTime},
				{A: ColumnTypeArray.Sub(ColumnTypeInt32), B: ColumnTypeArray.Sub(ColumnTypeInt32)},
				{A: ColumnTypeDateTime.With("Europe/Moscow"), B: ColumnTypeDateTime.With("UTC")},
				{A: ColumnTypeDateTime.With("Europe/Moscow"), B: ColumnTypeDateTime},
				{A: "Map(String,String)", B: "Map(String, String)"},
				{A: "Enum8('increment' = 1, 'gauge' = 2)", B: "Int8"},
				{A: "Int8", B: "Enum8('increment' = 1, 'gauge' = 2)"},
				{A: "Enum8('increment' = 1, 'gauge' = 2)", B: "Enum8"},
				{A: "Enum8", B: "Enum8('increment' = 1, 'gauge' = 2)"},
				{A: "Decimal256", B: "Decimal(76, 38)"},
				{A: "Nullable(Decimal256)", B: "Nullable(Decimal(76, 38))"},
				{A: "SimpleAggregateFunction(sum, UInt64)", B: "UInt64"},
				{A: "SimpleAggregateFunction(sum, UInt64)", B: "SimpleAggregateFunction(max, UInt64)"},
				{A: "SimpleAggregateFunction(anyLast, Nullable(String))", B: "Nullable(String)"},
				{A: "SimpleAggregateFunction(sum, Decimal(38, 2))", B: "Decimal128"},
				{A: "SimpleAggregateFunction(sumMap, Map(String, UInt64))", B: "Map(String,UInt64)"},
				{A: "SimpleAggregateFunction(f(1, 'a,(b'), Array(UInt64))", B: "Array(UInt64)"},
				{A: "Array(SimpleAggregateFunction(sum, UInt64))", B: "Array(UInt64)"},
				{A: "JSON(max_dynamic_paths=2)", B: "JSON"},
				{A: "JSON(max_dynamic_types=2, SKIP a, SKIP REGEXP 'b,c')", B: "JSON"},
				{A: "JSON(a UInt32, SHARED `a.b` Array(String))", B: "JSON"},
				{A: "Array(JSON(a UInt32))", B: "Array(JSON)"},
				{A: "Nullable(JSON(a UInt32))", B: "Nullable(JSON)"},
			} {
				assert.False(t, tt.A.Conflicts(tt.B),
					"%s ~ %s", tt.A, tt.B,
				)
				assert.False(t, tt.B.Conflicts(tt.A),
					"%s ~ %s", tt.B, tt.A,
				)
			}
		})
		t.Run("Incompatible", func(t *testing.T) {
			for _, tt := range []struct {
				A, B ColumnType
			}{
				{A: ColumnTypeInt64}, // blank
				{A: ColumnTypeInt32, B: ColumnTypeInt64},
				{A: ColumnTypeDateTime, B: ColumnTypeInt32},
				{A: ColumnTypeArray.Sub(ColumnTypeInt32), B: ColumnTypeArray.Sub(ColumnTypeInt64)},
				{A: "Map(String,String)", B: "Map(String,Int32)"},
				{A: "Enum16('increment' = 1, 'gauge' = 2)", B: "Int8"},
				{A: "SimpleAggregateFunction(sum, UInt64)", B: "Int64"},
				{A: "SimpleAggregateFunction(anyLast, Nullable(String))", B: "String"},
				{A: "SimpleAggregateFunction(sum)", B: "UInt64"},
				{A: "AggregateFunction(sum, UInt64)", B: "UInt64"},
				{A: "JSON(a UInt32)", B: "String"},
			} {
				assert.True(t, tt.A.Conflicts(tt.B),
					"%s !~ %s", tt.A, tt.B,
				)
				assert.True(t, tt.B.Conflicts(tt.A),
					"%s !~ %s", tt.B, tt.A,
				)
			}
		})
	})
}
