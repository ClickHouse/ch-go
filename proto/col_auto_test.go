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

func TestColAuto_InferAliases(t *testing.T) {
	for _, tc := range []struct{ name, canonical ColumnType }{
		{"BIGINT", "Int64"},
		{"BIGINT(20)", "Int64"},
		{"tinyint(1)", "Int8"},
		{"INT(11) UNSIGNED", "UInt32"},
		{"bigint(20) signed", "Int64"},
		{"tinyint(1)  Unsigned", "UInt8"},
		{"Nullable(SMALLINT(5) SIGNED)", "Nullable(Int16)"},
		{"Array(MEDIUMINT(8) UNSIGNED)", "Array(UInt32)"},
		{"LowCardinality(INT1(3) UNSIGNED)", "LowCardinality(UInt8)"},
		{"Int32(11)", "Int32"},
		{"FLOAT(12, 2)", "Float32"},
		{"double(15)", "Float64"},
		{"Nullable(INT(11))", "Nullable(Int32)"},
		{"Array(FLOAT(12,2))", "Array(Float32)"},
		{"LowCardinality(BIGINT(20))", "LowCardinality(Int64)"},
		{"tinyint unsigned", "UInt8"},
		{"YEAR", "UInt16"},
		{"smallint", "Int16"},
		{"int unsigned", "UInt32"},
		{"bigint unsigned", "UInt64"},
		{"iNtEgEr", "Int32"},
		{"double precision", "Float64"},
		{"BOOLEAN", "Bool"},
		{"bool", "Bool"},
		{"TEXT", "String"},
		{"VARCHAR(255)", "String"},
		{"binary(16)", "FixedString(16)"},
		{"INET4", "IPv4"},
		{"inet6", "IPv6"},
		{"DATE32", "Date32"},
		{"time", "Time32"},
		{"TIME64", "Time64"},
		{"date", "Date"},
		{"DATETIME", "DateTime"},
		{"DateTime32", "DateTime"},
		{"timestamp('Europe/Berlin')", "DateTime('Europe/Berlin')"},
		{"datetime64(3, 'Asia/Tokyo')", "DateTime64(3, 'Asia/Tokyo')"},
		{"decimal(9, 2)", "Decimal(9, 2)"},
		{"NUMERIC(20, 4)", "Decimal(20, 4)"},
		{"decimal64(3)", "Decimal64(3)"},
		{"Nullable(BIGINT)", "Nullable(Int64)"},
		{"Array(TEXT)", "Array(String)"},
		{"LowCardinality(varchar(20))", "LowCardinality(String)"},
		{"Array(Nullable(BIGINT))", "Array(Nullable(Int64))"},
	} {
		t.Run(tc.name.String(), func(t *testing.T) {
			var got, want ColAuto
			require.NoError(t, want.Infer(tc.canonical))
			require.NoError(t, got.Infer(tc.name))
			require.Equal(t, want, got)
			data := got.Data
			require.NoError(t, got.Infer(tc.canonical))
			require.Same(t, data, got.Data)
		})
	}
}

func TestColAuto_NoAlias(t *testing.T) {
	for _, name := range []ColumnType{
		"int64", "string", "array(Int8)", "VARCHAR(x)", "VARCHAR(2,3)", "VARCHAR(20) suffix", "OtherType",
		"INT(3,2)", "FLOAT(5,2,1)", "FLOAT(5,)", "BIGINT(x)", "FLOAT(12,2) suffix",
		"INT(x) UNSIGNED", "INT(3,2) SIGNED", "INT(11) UNSIGNED extra", "INT(11) suffix",
		"VARCHAR(20) SIGNED", "FLOAT(12,2) UNSIGNED", "Int32(11) UNSIGNED",
	} {
		var c ColAuto
		require.Error(t, c.Infer(name), name)
	}
}
