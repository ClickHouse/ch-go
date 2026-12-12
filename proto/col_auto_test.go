package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColAuto_Infer(t *testing.T) {
	for _, testCase := range []struct {
		input        ColumnType
		wantDataType ColumnType
		wantErr      string
	}{
		{input: ColumnTypeString},
		{input: ColumnTypeArray.Sub(ColumnTypeString)},
		{input: ColumnTypeArray.Sub(ColumnTypeLowCardinality.Sub(ColumnTypeString))},
		{input: ColumnTypeDate},
		{input: ColumnTypeDate32},
		{input: ColumnTypeInt8},
		{input: ColumnTypeInt16},
		{input: ColumnTypeArray.Sub(ColumnTypeInt16)},
		{input: ColumnTypeNullable.Sub(ColumnTypeInt16)},
		{input: ColumnTypeInt32},
		{input: ColumnTypeInt64},
		{input: ColumnTypeInt128},
		{input: ColumnTypeInt256},
		{input: ColumnTypeUInt8},
		{input: ColumnTypeUInt16},
		{input: ColumnTypeUInt32},
		{input: ColumnTypeUInt64},
		{input: ColumnTypeUInt128},
		{input: ColumnTypeUInt256},
		{input: ColumnTypeFloat32},
		{input: ColumnTypeFloat64},
		{input: ColumnTypeIPv4},
		{input: ColumnTypeIPv6},
		{input: ColumnTypeLowCardinality.Sub(ColumnTypeString)},
		{input: ColumnTypeDateTime.Sub("Europe/Berlin")},
		{input: ColumnTypeDateTime64.Sub("9")},
		{input: "Map(String, String)"},
		{input: "Enum8('hello'=1,'world'=2)"},
		{input: "Enum16('hello'=-1,'world'=10)"},
		{input: "IntervalSecond"},
		{input: "IntervalMinute"},
		{input: ColumnType(IntervalHour.String())},
		{input: ColumnTypeNothing},
		{input: "Nullable(Nothing)"},
		{input: "Array(Nothing)"},
		{input: ColumnTypeUUID},
		{input: ColumnTypeArray.Sub(ColumnTypeUUID)},
		{input: ColumnTypeNullable.Sub(ColumnTypeUUID)},
		{input: ColumnTypeDecimal},
		{input: ColumnTypeDecimal32},
		{input: ColumnTypeDecimal64},
		{input: ColumnTypeDecimal128},
		{input: ColumnTypeDecimal256},
		{input: "Decimal(2)"},
		{input: "Decimal(20, 2)"},
		{input: "Decimal32(1)"},
		{input: "Decimal64(2)"},
		{input: "Decimal128(3)"},
		{input: "Decimal256(4)"},
		{input: "Array(Nullable(Int8))"},
		{input: "Nullable(DateTime64(3))"},
		{input: "Time64", wantDataType: "Time64(3)"},
		{input: "Time64(0)", wantDataType: "Time64(0)"},
		{input: "Time64(3)", wantDataType: "Time64(3)"},
		{input: "Time64(6)", wantDataType: "Time64(6)"},
		{input: "Time64(9)", wantDataType: "Time64(9)"},
		{input: "Nullable(Time64(6))", wantDataType: "Nullable(Time64(6))"},
		{input: "Array(Time64(9))", wantDataType: "Array(Time64(9))"},
		{input: "Array(Nullable(Time64))", wantDataType: "Array(Nullable(Time64(3)))"},
		{input: "Time64(-1)", wantErr: "time64: precision must be between 0 and 9"},
		{input: "Time64(10)", wantErr: "time64: precision must be between 0 and 9"},
		{input: "Time64(foo)", wantErr: "time64: parse precision"},
		{input: "Nullable(Time64(10))", wantErr: "nullable: time64: precision must be between 0 and 9"},
		{input: "Array(Time64(foo))", wantErr: "array: time64: parse precision"},
	} {
		col := AutoResult("foo").Data.(*ColAuto)
		err := col.Infer(testCase.input)
		if testCase.wantErr != "" {
			require.ErrorContains(t, err, testCase.wantErr, "infer %s", testCase.input)
			continue
		}

		require.NoError(t, err, "infer %s", testCase.input)
		require.Equal(t, testCase.input, col.Type())
		if testCase.wantDataType != "" {
			require.Equal(t, testCase.wantDataType, col.Data.Type(), "infer %s", testCase.input)
		}
		col.Reset()
		require.Zero(t, col.Rows(), "reset %s", testCase.input)
	}
}
