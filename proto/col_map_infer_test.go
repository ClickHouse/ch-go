package proto

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCutTypeArg(t *testing.T) {
	for _, tc := range []struct {
		in, before, after string
		found             bool
	}{
		{"String, String", "String", " String", true},
		{"String,String", "String", "String", true},
		{"String", "String", "", false},
		{"", "", "", false},
		{"String, DateTime64(3, 'UTC')", "String", " DateTime64(3, 'UTC')", true},
		{"String, Map(String, String)", "String", " Map(String, String)", true},
		{"Map(String, Int32), String", "Map(String, Int32)", " String", true},
		{"Enum8('a' = 1, 'b' = 2), String", "Enum8('a' = 1, 'b' = 2)", " String", true},
		{"Tuple(String, Array(Int32)), Int32", "Tuple(String, Array(Int32))", " Int32", true},
		// Commas and parentheses in quoted names are not separators.
		{"Enum8('a,b' = 1), String", "Enum8('a,b' = 1)", " String", true},
		{"Enum8('a)' = 1, 'b(' = 2), String", "Enum8('a)' = 1, 'b(' = 2)", " String", true},
		{`Enum8('it\'s,' = 1), String`, `Enum8('it\'s,' = 1)`, " String", true},
		{"Tuple(`a,b` String), String", "Tuple(`a,b` String)", " String", true},
		{"String, Enum8('a,b' = 1)", "String", " Enum8('a,b' = 1)", true},
	} {
		before, after, found := cutTypeArg(tc.in)
		require.Equal(t, tc.found, found, tc.in)
		require.Equal(t, tc.before, before, tc.in)
		require.Equal(t, tc.after, after, tc.in)
	}
}

func TestColMap_Infer(t *testing.T) {
	newNested := func() *ColMap[string, map[string]string] {
		return NewMap[string, map[string]string](new(ColStr),
			NewMap[string, string](new(ColStr), new(ColStr)))
	}

	t.Run("DateTime64 with time zone", func(t *testing.T) {
		v := NewMap[string, time.Time](new(ColStr), new(ColDateTime64))
		require.NoError(t, v.Infer("Map(String, DateTime64(3, 'UTC'))"))
		require.Equal(t, ColumnType("Map(String, DateTime64(3, 'UTC'))"), v.Type())
	})
	t.Run("Nested map", func(t *testing.T) {
		v := newNested()
		require.NoError(t, v.Infer("Map(String, Map(String, String))"))
		require.Equal(t, ColumnType("Map(String, Map(String, String))"), v.Type())
	})
	t.Run("Enum key", func(t *testing.T) {
		v := NewMap[string, string](new(ColEnum), new(ColStr))
		require.NoError(t, v.Infer("Map(Enum8('a' = 1, 'b' = 2), String)"))
		require.Equal(t, ColumnType("Enum8('a' = 1, 'b' = 2)"), v.Keys.Type())
		require.Equal(t, ColumnType("String"), v.Values.Type())
	})
	t.Run("Enum16 value", func(t *testing.T) {
		v := NewMap[string, string](new(ColStr), new(ColEnum))
		require.NoError(t, v.Infer("Map(String, Enum16('a' = 1, 'b' = 2))"))
		require.Equal(t, ColumnType("Enum16('a' = 1, 'b' = 2)"), v.Values.Type())
	})
	t.Run("Array of maps", func(t *testing.T) {
		v := NewMap[string, []map[string]string](new(ColStr),
			NewArray[map[string]string](NewMap[string, string](new(ColStr), new(ColStr))))
		require.NoError(t, v.Infer("Map(String, Array(Map(String, String)))"))
		require.Equal(t, ColumnType("Map(String, Array(Map(String, String)))"), v.Type())
	})
	t.Run("No comma", func(t *testing.T) {
		// Still works.
		v := NewMap[string, string](new(ColStr), new(ColStr))
		require.NoError(t, v.Infer("Map(String,String)"))
		require.NoError(t, v.Infer("Map(String, String)"))
	})
	t.Run("Reuse", func(t *testing.T) {
		// A column is inferred again for every data block it is used for.
		v := NewMap[string, time.Time](new(ColStr), new(ColDateTime64))
		for i := 0; i < 3; i++ {
			require.NoError(t, v.Infer("Map(String, DateTime64(3, 'UTC'))"))
		}
		require.Equal(t, ColumnType("Map(String, DateTime64(3, 'UTC'))"), v.Type())
		// A different precision replaces the previous one.
		require.NoError(t, v.Infer("Map(String, DateTime64(6, 'UTC'))"))
		require.Equal(t, ColumnType("Map(String, DateTime64(6, 'UTC'))"), v.Type())

		n := NewMap[string, string](new(ColEnum), new(ColStr))
		for i := 0; i < 3; i++ {
			require.NoError(t, n.Infer("Map(Enum8('a' = 1, 'b' = 2), String)"))
		}
	})
	t.Run("Invalid", func(t *testing.T) {
		for _, typ := range []ColumnType{
			"Map",
			"Map()",
			"Map(String)",
			"Map(String, String, String)",
			"Map(String, DateTime64(3, 'UTC'), String)",
			"Map(Map(String, String))",
		} {
			v := NewMap[string, string](new(ColStr), new(ColStr))
			require.Error(t, v.Infer(typ), typ)
		}
	})
}
