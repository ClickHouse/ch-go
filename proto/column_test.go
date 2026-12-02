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
				{A: "Variant(Int64, String)", B: "Variant(Int64,String)"},
				{A: "Variant(Decimal(9, 2), String)", B: "Variant(Decimal32, String)"},
				{A: "Variant(DateTime('UTC'), String)", B: "Variant(DateTime, String)"},
				{A: "Variant(Array(Int8), Map(String, Int64))", B: "Variant(Array(Int8), Map(String,Int64))"},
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
				{A: "Variant(Int64, String)", B: "Variant(Int64, UInt8)"},
				{A: "Variant(Int64, String)", B: "Variant(String, Int64)"},
				{A: "Variant(Int64, String)", B: "Variant(Int64)"},
				{A: "Variant(Int64, String)", B: "Variant(Int64, String, UInt8)"},
				{A: "Variant(Array(Int8), String)", B: "Variant(Array(Int16), String)"},
				{A: "Variant(Int64, String)", B: "Tuple(Int64, String)"},
				{A: "Variant()", B: "Variant(Int64)"},
				{A: "Variant(Int64, String, UInt8)", B: "Variant(Int64, String)"},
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

func TestColumnType_Elems(t *testing.T) {
	for _, tc := range []struct {
		in  ColumnType
		out []ColumnType
	}{
		{in: ""},
		{in: "Int64"},
		{in: "Variant"},
		{in: "Variant()"},
		{in: "Variant(Int64)", out: []ColumnType{"Int64"}},
		{in: "Variant(Int64, String)", out: []ColumnType{"Int64", "String"}},
		{in: "Variant(Int64,String)", out: []ColumnType{"Int64", "String"}},
		{in: "Tuple( Int64 ,  String )", out: []ColumnType{"Int64", "String"}},
		{
			in:  "Variant(Array(Tuple(Int8, String)), Map(String, Array(Int64)), UInt8)",
			out: []ColumnType{"Array(Tuple(Int8, String))", "Map(String, Array(Int64))", "UInt8"},
		},
		{
			in:  "Variant(Decimal(9, 2), DateTime('Europe/Berlin'), DateTime64(3, 'UTC'))",
			out: []ColumnType{"Decimal(9, 2)", "DateTime('Europe/Berlin')", "DateTime64(3, 'UTC')"},
		},
		{
			in:  `Variant(Enum8('a, b' = 1, 'c)' = 2, 'd\', e' = 3), String)`,
			out: []ColumnType{`Enum8('a, b' = 1, 'c)' = 2, 'd\', e' = 3)`, "String"},
		},
		{
			in:  "Tuple(a Int64, b Array(String), c Tuple(x Int8, y Int8))",
			out: []ColumnType{"a Int64", "b Array(String)", "c Tuple(x Int8, y Int8)"},
		},
		{
			in:  "Tuple(`a, (b` Int64, `c)` String)",
			out: []ColumnType{"`a, (b` Int64", "`c)` String"},
		},
		{
			in:  `Tuple("a, b" Int64, "c)" String)`,
			out: []ColumnType{`"a, b" Int64`, `"c)" String`},
		},
		{
			in:  "Map(String, Variant(Int64, String))",
			out: []ColumnType{"String", "Variant(Int64, String)"},
		},
	} {
		assert.Equal(t, tc.out, tc.in.Elems(), "%s", tc.in)
	}
}
