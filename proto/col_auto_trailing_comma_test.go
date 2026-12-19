package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumnType_trimTrailingCommas(t *testing.T) {
	for _, tt := range []struct {
		in, want ColumnType
	}{
		{"String", "String"},
		{"Array(Int8)", "Array(Int8)"},
		{"Array(Int8,)", "Array(Int8)"},
		{"Array(Int8, )", "Array(Int8)"},
		{"Array(Int8 ,\n)", "Array(Int8)"},
		{"Map(String, String,)", "Map(String, String)"},
		{"Array(Nullable(Int8,),)", "Array(Nullable(Int8))"},
		{"Enum8('a' = 1, 'b' = 2,)", "Enum8('a' = 1, 'b' = 2)"},
		// Commas in quoted text stay.
		{"Enum8('a,)' = 1)", "Enum8('a,)' = 1)"},
		{`Enum8('a\',)' = 1,)`, `Enum8('a\',)' = 1)`},
		{"Enum8('it''s,)' = 1,)", "Enum8('it''s,)' = 1)"},
		{"Tuple(`a,)` Int8,)", "Tuple(`a,)` Int8)"},
		{`Tuple("a,)" Int8,)`, `Tuple("a,)" Int8)`},
		// A comma that isn't the last one in the list stays.
		{"Tuple(Int8, String)", "Tuple(Int8, String)"},
	} {
		require.Equal(t, tt.want, tt.in.trimTrailingCommas(), "%q", tt.in)
	}
}

func TestColAuto_InferTrailingComma(t *testing.T) {
	for _, tt := range []struct {
		in, want ColumnType
	}{
		{"Enum8('a' = 1, 'b' = 2,)", "Enum8('a' = 1, 'b' = 2)"},
		{"Enum16('a' = 1, 'b' = 2, )", "Enum16('a' = 1, 'b' = 2)"},
		{"Array(Int8,)", "Array(Int8)"},
		{"Nullable(Int8,)", "Nullable(Int8)"},
		{"LowCardinality(String,)", "LowCardinality(String)"},
		{"Map(String, String,)", "Map(String, String)"},
		{"FixedString(8,)", "FixedString(8)"},
		{"DateTime('UTC',)", "DateTime('UTC')"},
		{"DateTime64(3, 'UTC',)", "DateTime64(3, 'UTC')"},
		{"Decimal(9, 2,)", "Decimal(9, 2)"},
	} {
		t.Run(tt.in.String(), func(t *testing.T) {
			var got, want ColAuto
			require.NoError(t, got.Infer(tt.in))
			require.NoError(t, want.Infer(tt.want))
			require.Equal(t, want.Data.Type(), got.Data.Type())
			require.Equal(t, tt.want, got.DataType)
		})
	}
}

func TestInferTrailingComma(t *testing.T) {
	t.Run("DateTime64 without a time zone", func(t *testing.T) {
		var c ColDateTime64
		require.NoError(t, c.Infer("DateTime64(3,)"))
		require.Equal(t, Precision(3), c.Precision)
		require.Nil(t, c.Location)
	})
	t.Run("DateTime64 with a time zone", func(t *testing.T) {
		var c ColDateTime64
		require.NoError(t, c.Infer("DateTime64(3, 'Europe/Berlin',)"))
		require.Equal(t, "Europe/Berlin", c.Location.String())
	})
	t.Run("DateTime", func(t *testing.T) {
		var c ColDateTime
		require.NoError(t, c.Infer("DateTime('Europe/Berlin',)"))
		require.Equal(t, "Europe/Berlin", c.Location.String())
	})
	t.Run("Map", func(t *testing.T) {
		require.NoError(t, NewMap[string, int8](new(ColStr), new(ColInt8)).Infer("Map(String, Int8,)"))
	})
	t.Run("Time64", func(t *testing.T) {
		var c ColTime64
		require.NoError(t, c.Infer("Time64(3,)"))
		require.Equal(t, Precision(3), c.Precision)
	})
	t.Run("QBit", func(t *testing.T) {
		elem, dim, err := ParseQBitType("QBit(Float32, 8,)")
		require.NoError(t, err)
		require.Equal(t, ColumnTypeFloat32, elem)
		require.Equal(t, 8, dim)
	})
}
