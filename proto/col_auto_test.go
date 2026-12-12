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

func TestColAuto_InferDateTimePrecision(t *testing.T) {
	// The server reads DateTime(P[, tz]) with P > 0 as DateTime64(P[, tz]),
	// and DateTime(0[, tz]) as DateTime[(tz)].
	for _, tt := range []struct {
		columnType ColumnType
		inner      ColumnType
	}{
		{"DateTime(3)", "DateTime64(3)"},
		{"DateTime(9)", "DateTime64(9)"},
		{"DateTime(3, 'UTC')", "DateTime64(3, 'UTC')"},
		{"Nullable(DateTime(6))", "Nullable(DateTime64(6))"},
		{"Array(DateTime(3, 'UTC'))", "Array(DateTime64(3, 'UTC'))"},
		{"DateTime(0)", "DateTime"},
		{"DateTime(0, 'UTC')", "DateTime('UTC')"},
		{"DateTime('UTC')", "DateTime('UTC')"},
	} {
		t.Run(string(tt.columnType), func(t *testing.T) {
			var c ColAuto
			require.NoError(t, c.Infer(tt.columnType))
			require.Equal(t, tt.columnType, c.Type())
			require.Equal(t, tt.inner, c.Data.Type())
		})
	}

	var c64 ColAuto
	require.NoError(t, c64.Infer("DateTime(3, 'Europe/Berlin')"))
	v := c64.Data.(*ColDateTime64)
	require.Equal(t, Precision(3), v.Precision)
	require.Equal(t, "Europe/Berlin", v.Location.String())

	var c32 ColAuto
	require.NoError(t, c32.Infer("DateTime(0, 'Europe/Berlin')"))
	require.Equal(t, "Europe/Berlin", c32.Data.(*ColDateTime).Location.String())

	require.Error(t, new(ColAuto).Infer("DateTime(10)"))
}

func TestColAuto_InferDateTimePrecisionChange(t *testing.T) {
	// DateTime(3) and DateTime have different widths, so a new Infer must replace the column.
	var c ColAuto
	require.NoError(t, c.Infer("DateTime(3)"))
	require.IsType(t, &ColDateTime64{}, c.Data)

	require.NoError(t, c.Infer("DateTime"))
	require.IsType(t, &ColDateTime{}, c.Data)
	require.Equal(t, ColumnType("DateTime"), c.Type())

	require.NoError(t, c.Infer("DateTime(6, 'UTC')"))
	require.IsType(t, &ColDateTime64{}, c.Data)

	require.NoError(t, c.Infer("DateTime(0, 'UTC')"))
	require.IsType(t, &ColDateTime{}, c.Data)
}
