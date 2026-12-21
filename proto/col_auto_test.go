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

func TestColAuto_InferDateTime64Whitespace(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input ColumnType
		want  ColumnType
	}{
		{"tab after comma", "DateTime64(3,\t'UTC')", "DateTime64(3, 'UTC')"},
		{"line feed before closing parenthesis", "DateTime64(3\n)", "DateTime64(3)"},
		{"carriage return after zone", "DateTime64(3, 'UTC'\r)", "DateTime64(3, 'UTC')"},
		{"form feed before precision", "DateTime64(\f3)", "DateTime64(3)"},
		{"vertical tab after precision", "DateTime64(3\v)", "DateTime64(3)"},
		{"nested column", "Array(Nullable(DateTime64(\t3\r,\v'UTC'\f)))", "Array(Nullable(DateTime64(3, 'UTC')))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c ColAuto
			require.NoError(t, c.Infer(tc.input))
			require.Equal(t, tc.want, c.Data.Type())
		})
	}
}

func TestColAuto_InferDateTime64RejectsInvalidArguments(t *testing.T) {
	for _, input := range []ColumnType{
		"DateTime64(\t10)",
		"DateTime64(3, '\tUTC')",
	} {
		var c ColAuto
		require.Error(t, c.Infer(input), "%q", input)
	}
}
