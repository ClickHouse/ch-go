package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// ColEnum.Infer must reject enums with duplicate names or numbers, like the
// server does ("All the strings and numbers must be different").
func TestColEnum_Parse_Duplicate(t *testing.T) {
	for _, tc := range []struct {
		name string
		t    ColumnType
		err  string
	}{
		{"Enum8 number", "Enum8('a' = 1, 'b' = 1)", "duplicate enum number 1"},
		{"Enum8 name", "Enum8('a' = 1, 'a' = 2)", `duplicate enum name "a"`},
		{"Enum16 number", "Enum16('a' = 1, 'b' = 1)", "duplicate enum number 1"},
		{"Enum16 name", "Enum16('a' = 1, 'a' = 2)", `duplicate enum name "a"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A fresh column for every case, so that one case cannot
			// influence another.
			var e ColEnum
			err := e.Infer(tc.t)
			require.Error(t, err)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

// The same ColEnum is inferred again for every data block and every query it
// is used for, so Infer must not treat the entries of an earlier Infer as
// duplicates and must replace them with the new definition.
func TestColEnum_Infer_Reuse(t *testing.T) {
	var e ColEnum
	require.NoError(t, e.Infer("Enum8('foo' = 1, 'bar' = 2)"))
	// Same type again, as for the second block of a result.
	require.NoError(t, e.Infer("Enum8('foo' = 1, 'bar' = 2)"))
	require.Equal(t, map[int]string{1: "foo", 2: "bar"}, e.rawToStr)
	require.Equal(t, map[string]int{"foo": 1, "bar": 2}, e.strToRaw)

	// A different definition replaces the previous one.
	require.NoError(t, e.Infer("Enum8('foo' = 2, 'baz' = 3)"))
	require.Equal(t, map[int]string{2: "foo", 3: "baz"}, e.rawToStr)
	require.Equal(t, map[string]int{"foo": 2, "baz": 3}, e.strToRaw)
}

// A failed Infer must not leave a partial mapping that makes a later, valid
// Infer on the same column fail or keeps stale entries.
func TestColEnum_Infer_FailedKeepsNoState(t *testing.T) {
	var e ColEnum
	require.Error(t, e.Infer("Enum8('a' = 1, 'b' = 1)"))
	require.Empty(t, e.rawToStr)
	require.Empty(t, e.strToRaw)

	require.NoError(t, e.Infer("Enum8('a' = 1, 'b' = 2)"))
	require.Equal(t, map[int]string{1: "a", 2: "b"}, e.rawToStr)

	// A failure after a successful Infer keeps the previous mapping.
	require.Error(t, e.Infer("Enum8('a' = 1, 'a' = 2)"))
	require.Equal(t, map[int]string{1: "a", 2: "b"}, e.rawToStr)
	require.Equal(t, map[string]int{"a": 1, "b": 2}, e.strToRaw)
}

// An Enum type with an unsupported base must not replace the mapping of a
// previous successful Infer.
func TestColEnum_Infer_InvalidBaseKeepsState(t *testing.T) {
	var e ColEnum
	require.NoError(t, e.Infer("Enum8('a' = 1, 'b' = 2)"))
	require.Error(t, e.Infer("Enum32('c' = 3)"))
	require.Equal(t, map[int]string{1: "a", 2: "b"}, e.rawToStr)
	require.Equal(t, map[string]int{"a": 1, "b": 2}, e.strToRaw)
	require.Equal(t, ColumnType("Enum8('a' = 1, 'b' = 2)"), e.t)
}
