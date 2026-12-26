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

func TestColumnType_BaseWhitespace(t *testing.T) {
	for _, tc := range []struct {
		t    ColumnType
		base ColumnType
		elem ColumnType
	}{
		{"Array (Int8)", ColumnTypeArray, "Int8"},
		{"Nullable\t(Int8)", ColumnTypeNullable, "Int8"},
		{"Nullable\n(Int8)", ColumnTypeNullable, "Int8"},
		{"Decimal (9, 2)", ColumnTypeDecimal, "9, 2"},
		{"Enum8 ('a' = 1)", ColumnTypeEnum8, "'a' = 1"},
	} {
		t.Run(tc.t.String(), func(t *testing.T) {
			require.Equal(t, tc.base, tc.t.Base())
			require.Equal(t, tc.elem, tc.t.Elem())
		})
	}
}

func TestColumnType_ConflictsWhitespace(t *testing.T) {
	for _, tc := range []struct{ a, b ColumnType }{
		{"Array (Int8)", "Array(Int8)"},
		{"Array(Int8)", "Array (Int8)"},
		{"Nullable\t(Int8)", "Nullable(Int8)"},
		{"Array(Nullable (Int8))", "Array(Nullable(Int8))"},
		{"Decimal (9, 2)", "Decimal(9, 2)"},
		{"Enum8 ('a' = 1)", "Enum8('a' = 1)"},
		{"Map (String, String)", "Map(String, String)"},
		{"Map(String, Array (Int8))", "Map(String, Array(Int8))"},
		{"Tuple (Int8, String)", "Tuple(Int8, String)"},
		{"Tuple\t(Int8, String)", "Tuple(Int8,String)"},
		{"FixedString (16)", "FixedString(16)"},
		{"QBit (Float32, 8)", "QBit(Float32, 8)"},
		{"Tuple (`it's a` Int8, `x (y)` String)", "Tuple(`it's a` Int8, `x (y)` String)"},
		{"Tuple (\"it's a\" Int8, \"x (y)\" String)", "Tuple(\"it's a\" Int8, \"x (y)\" String)"},
		{"Tuple (`a\\`b (c)` Int8)", "Tuple(`a\\`b (c)` Int8)"},
		{"Tuple (`a``b (c)` Int8)", "Tuple(`a``b (c)` Int8)"},
		{"Tuple (`a\"b` Int8, `c (d)` Int8)", "Tuple(`a\"b` Int8, `c (d)` Int8)"},
	} {
		require.Falsef(t, tc.a.Conflicts(tc.b), "%q vs %q", tc.a, tc.b)
	}
	require.True(t, ColumnType("Array (Int8)").Conflicts("Array(String)"))
	require.True(t, ColumnType("Map (String, String)").Conflicts("Map(String, Int8)"))
	require.True(t, ColumnType("FixedString (16)").Conflicts("FixedString(8)"))
	require.True(t, ColumnType("Tuple(`x (y)` Int8)").Conflicts("Tuple(`x(y)` Int8)"))
	require.True(t, ColumnType("Tuple(\"x (y)\" Int8)").Conflicts("Tuple(\"x(y)\" Int8)"))
	require.True(t, ColumnType("Tuple(`it's (a)` Int8)").Conflicts("Tuple(`it's(a)` Int8)"))
}
