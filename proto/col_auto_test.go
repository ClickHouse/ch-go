package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColAuto_Infer(t *testing.T) {
	for _, columnType := range []ColumnType{
		ColumnTypeString,
		ColumnTypeArray.Sub(ColumnTypeString),
		ColumnTypeArray.Sub(ColumnTypeLowCardinality.Sub(ColumnTypeString)),
		ColumnTypeDate,
		ColumnTypeDate32,
		ColumnTypeInt8,
		ColumnTypeInt16,
		ColumnTypeArray.Sub(ColumnTypeInt16),
		ColumnTypeNullable.Sub(ColumnTypeInt16),
		ColumnTypeInt32,
		ColumnTypeInt64,
		ColumnTypeInt128,
		ColumnTypeInt256,
		ColumnTypeUInt8,
		ColumnTypeUInt16,
		ColumnTypeUInt32,
		ColumnTypeUInt64,
		ColumnTypeUInt128,
		ColumnTypeUInt256,
		ColumnTypeFloat32,
		ColumnTypeFloat64,
		ColumnTypeIPv4,
		ColumnTypeIPv6,
		ColumnTypeLowCardinality.Sub(ColumnTypeString),
		ColumnTypeDateTime.Sub("Europe/Berlin"),
		ColumnTypeDateTime64.Sub("9"),
		"Map(String, String)",
		"Enum8('hello'=1,'world'=2)",
		"Enum16('hello'=-1,'world'=10)",
		"IntervalSecond",
		"IntervalMinute",
		ColumnType(IntervalHour.String()),
		ColumnTypeNothing,
		"Nullable(Nothing)",
		"Array(Nothing)",
		ColumnTypeUUID,
		ColumnTypeArray.Sub(ColumnTypeUUID),
		ColumnTypeNullable.Sub(ColumnTypeUUID),
		ColumnTypeDecimal,
		ColumnTypeDecimal32,
		ColumnTypeDecimal64,
		ColumnTypeDecimal128,
		ColumnTypeDecimal256,
		"Decimal(2)",
		"Decimal(20, 2)",
		"Decimal32(1)",
		"Decimal64(2)",
		"Decimal128(3)",
		"Decimal256(4)",
		"Array(Nullable(Int8))",
		"Nullable(DateTime64(3))",
	} {
		r := AutoResult("foo")
		require.NoError(t, r.Data.(Inferable).Infer(columnType))
		require.Equal(t, columnType, r.Data.Type())
		r.Data.Reset()
		require.Equal(t, 0, r.Data.Rows())
	}
}

func TestColAuto_InferWhitespace(t *testing.T) {
	for _, tc := range []struct{ t, same ColumnType }{
		{"Array (Int8)", "Array(Int8)"},
		{"Nullable\t(Int8)", "Nullable(Int8)"},
		{"LowCardinality (String)", "LowCardinality(String)"},
		{"Decimal (9, 2)", "Decimal(9, 2)"},
		{"Enum8 ('a' = 1)", "Enum8('a' = 1)"},
		{"DateTime ('UTC')", "DateTime('UTC')"},
		{"DateTime64 (3)", "DateTime64(3)"},
		{"FixedString (8)", "FixedString(8)"},
		{"Map (String, String)", "Map(String, String)"},
		{"Array(Nullable (Int8))", "Array(Nullable(Int8))"},
	} {
		t.Run(tc.t.String(), func(t *testing.T) {
			var want, got ColAuto
			require.NoError(t, want.Infer(tc.same))
			require.NoError(t, got.Infer(tc.t))
			require.IsType(t, want.Data, got.Data)
			require.Equal(t, tc.t, got.Type())
		})
	}
}

func TestColEnum_InferWhitespace(t *testing.T) {
	var e ColEnum
	require.NoError(t, e.Infer("Enum8 ('a' = 1)"))
	require.Equal(t, ColumnTypeEnum8, e.base)
}
