package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColEnum_InferDoubleEquals(t *testing.T) {
	for _, tt := range []struct {
		typ ColumnType
		raw int
	}{
		{typ: "Enum8('a' = 1, 'b' = 3)", raw: 3},
		{typ: "Enum8('a' = 1, 'b' == 3)", raw: 3},
		{typ: "Enum8('a' == 1, 'b' = 3)", raw: 3},
		{typ: "Enum8('a'==1,'b'==3)", raw: 3},
		{typ: "Enum8('a' = 1, 'b' == -3)", raw: -3},
		{typ: "Enum16('a' = 1, 'b' == 1000)", raw: 1000},
	} {
		t.Run(tt.typ.String(), func(t *testing.T) {
			var col ColEnum
			require.NoError(t, col.Infer(tt.typ))
			require.Equal(t, map[string]int{"a": 1, "b": tt.raw}, col.strToRaw)
			require.Equal(t, map[int]string{1: "a", tt.raw: "b"}, col.rawToStr)

			col.Append("b")
			require.NoError(t, col.Prepare())

			var auto ColAuto
			require.NoError(t, auto.Infer(tt.typ))
		})
	}
	for _, typ := range []ColumnType{
		"Enum8('a' === 1, 'b' = 3)",
		"Enum8('a' = = 1, 'b' = 3)",
		"Enum8('a' ==, 'b' = 3)",
	} {
		t.Run(typ.String(), func(t *testing.T) {
			var col ColEnum
			require.Error(t, col.Infer(typ))
		})
	}
}
