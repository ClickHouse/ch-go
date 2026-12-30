package proto

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColEnumLiterals(t *testing.T) {
	for _, tc := range []struct {
		typ   ColumnType
		label string
		wire  []byte
	}{
		{"Enum8(x'61' = 5, 'b' = 6)", "a", []byte{5}},
		{"Enum8(X'0061' = -0x5)", "\x00a", []byte{251}},
		{"Enum8(b'01100001' = 0b101)", "a", []byte{5}},
		{"Enum8(B'101000001' = 0X7F)", "\x01A", []byte{127}},
		{"Enum8(b'001100001' = -0b1000_0000)", "a", []byte{128}},
		{"Enum8(x'F61' = 1_0)", "\x0fa", []byte{10}},
		{"Enum8(b'0' = 0)", "\x00", []byte{0}},
		{"Enum8(x'' = +0x5)", "", []byte{5}},
		{"Enum8('x61' = 010)", "x61", []byte{10}},
		{"Enum8('a' = +5)", "a", []byte{5}},
		{"Enum16('a' = 0x3_E8)", "a", []byte{232, 3}},
		{"Enum16(x'612C3D' = -32_768)", "a,=", []byte{0, 128}},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			var col ColEnum
			require.NoError(t, col.Infer(tc.typ))
			col.Append(tc.label)
			require.NoError(t, col.Prepare())
			var buf Buffer
			col.EncodeColumn(&buf)
			require.Equal(t, tc.wire, buf.Buf)

			var auto ColAuto
			require.NoError(t, auto.Infer(tc.typ))
			require.NoError(t, auto.DecodeColumn(NewReader(bytes.NewReader(tc.wire)), 1))
			require.Equal(t, tc.label, auto.Data.(*ColEnum).Row(0))
		})
	}
}

func TestColEnumInvalidLiterals(t *testing.T) {
	for _, typ := range []ColumnType{
		"Enum8(x'GG' = 1)",
		"Enum8(b'102' = 1)",
		"Enum8(x'61 = 1)",
		"Enum8('a' = 0b102)",
		"Enum8('a' = 0B101)",
		"Enum8('a' = 0x_5)",
		"Enum8('a' = 0o5)",
		"Enum8('a' = 1__0)",
		"Enum8('a' = 1_)",
		"Enum8('a' = -_1)",
		"Enum8('a' = 0x80)",
		"Enum16('a' = -32_769)",
	} {
		var col ColEnum
		require.Error(t, col.Infer(typ), typ.String())
	}

	var col ColEnum
	require.NoError(t, col.Infer("Enum8(x'61' = 5)"))
	col.Append("x'61")
	require.Error(t, col.Prepare())
}
