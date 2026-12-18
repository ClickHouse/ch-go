package proto

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// wrapCase is a column that has a state prefix, a Prepare step or an Infer
// step, so it needs the optional interfaces of the wrapped column.
type wrapCase struct {
	name string
	// new returns a new empty column, ready to decode into.
	new func(t *testing.T) Column
	// fill appends the rows to the column that new returned.
	fill func(c Column)
	// rows returns the values of the column.
	rows func(c Column) []string
}

func wrapCases() []wrapCase {
	enumType := ColumnType("Enum8('a' = 1, 'b' = 2)")
	return []wrapCase{
		{
			name: "LowCardinality",
			new: func(*testing.T) Column {
				return new(ColStr).LowCardinality()
			},
			fill: func(c Column) {
				c.(*ColLowCardinality[string]).AppendArr([]string{"a", "b", "a"})
			},
			rows: func(c Column) (v []string) {
				lc := c.(*ColLowCardinality[string])
				for i := 0; i < lc.Rows(); i++ {
					v = append(v, lc.Row(i))
				}
				return v
			},
		},
		{
			name: "ArrayLowCardinality",
			new: func(*testing.T) Column {
				return new(ColStr).LowCardinality().Array()
			},
			fill: func(c Column) {
				c.(*ColArr[string]).Append([]string{"a", "b", "a"})
				c.(*ColArr[string]).Append([]string{"c"})
			},
			rows: func(c Column) (v []string) {
				arr := c.(*ColArr[string])
				for i := 0; i < arr.Rows(); i++ {
					v = append(v, arr.Row(i)...)
				}
				return v
			},
		},
		{
			name: "JSON",
			new: func(*testing.T) Column {
				return new(ColJSONStr)
			},
			fill: func(c Column) {
				c.(*ColJSONStr).Append(`{"a":1}`)
				c.(*ColJSONStr).Append(`{"a":2}`)
			},
			rows: func(c Column) (v []string) {
				js := c.(*ColJSONStr)
				_ = js.ForEach(func(_ int, s string) error {
					v = append(v, s)
					return nil
				})
				return v
			},
		},
		{
			name: "Enum8",
			new: func(t *testing.T) Column {
				e := new(ColEnum)
				require.NoError(t, e.Infer(enumType))
				return e
			},
			fill: func(c Column) {
				c.(*ColEnum).Append("b")
				c.(*ColEnum).Append("a")
			},
			rows: func(c Column) []string {
				return append([]string(nil), c.(*ColEnum).Values...)
			},
		},
		{
			name: "NoState",
			new: func(*testing.T) Column {
				return new(ColStr)
			},
			fill: func(c Column) {
				c.(*ColStr).Append("a")
				c.(*ColStr).Append("b")
			},
			rows: func(c Column) (v []string) {
				s := c.(*ColStr)
				for i := 0; i < s.Rows(); i++ {
					v = append(v, s.Row(i))
				}
				return v
			},
		},
	}
}

func encodeRawBlock(t *testing.T, c Column) []byte {
	t.Helper()
	var b Buffer
	block := Block{Rows: c.Rows(), Columns: 1}
	require.NoError(t, block.EncodeRawBlock(&b, Version, []InputColumn{{Name: "x", Data: c}}))
	return b.Buf
}

func writeBlock(t *testing.T, c Column) []byte {
	t.Helper()
	var (
		out bytes.Buffer
		buf Buffer
	)
	w := NewWriter(&out, &buf)
	block := Block{Rows: c.Rows(), Columns: 1}
	require.NoError(t, block.WriteBlock(w, Version, []InputColumn{{Name: "x", Data: c}}))
	_, err := w.Flush()
	require.NoError(t, err)
	return out.Bytes()
}

// A wrapped column must encode and decode as the column without a wrapper.
func TestAlias_Stateful(t *testing.T) {
	for _, tc := range wrapCases() {
		t.Run(tc.name, func(t *testing.T) {
			plain := tc.new(t)
			tc.fill(plain)
			want := tc.rows(plain)
			require.NotEmpty(t, want)

			aliasOf := func(c Column) Column {
				return Alias(c, c.Type())
			}

			t.Run("Encode", func(t *testing.T) {
				filled := func() Column {
					c := tc.new(t)
					tc.fill(c)
					return c
				}
				require.Equal(t, encodeRawBlock(t, filled()), encodeRawBlock(t, aliasOf(filled())), "EncodeRawBlock")
				require.Equal(t, writeBlock(t, filled()), writeBlock(t, aliasOf(filled())), "WriteBlock")
			})
			t.Run("Decode", func(t *testing.T) {
				data := encodeRawBlock(t, plain)

				// Same result column, wrapped and not wrapped.
				for _, wrap := range []bool{false, true} {
					c := tc.new(t)
					target := c
					if wrap {
						target = aliasOf(c)
					}
					block := Block{Rows: plain.Rows(), Columns: 1}
					r := NewReader(bytes.NewReader(data))
					require.NoError(t, block.DecodeRawBlock(r, Version, Results{
						{Name: "x", Data: target},
					}), "wrap=%v", wrap)
					require.Equal(t, want, tc.rows(c), "wrap=%v", wrap)
				}
			})
		})
	}
}

// Infer on a wrapped column that is reused for several blocks must give the
// same result each time.
func TestAlias_Enum_InferTwice(t *testing.T) {
	var e ColEnum
	col := Alias(&e, "Enum8('a' = 1, 'b' = 2)")

	data := func() []byte {
		src := new(ColEnum)
		require.NoError(t, src.Infer("Enum8('a' = 1, 'b' = 2)"))
		src.Append("b")
		src.Append("a")
		return encodeRawBlock(t, src)
	}()

	for i := 0; i < 2; i++ {
		block := Block{Rows: 2, Columns: 1}
		require.NoError(t, block.DecodeRawBlock(NewReader(bytes.NewReader(data)), Version, Results{
			{Name: "x", Data: col},
		}), "pass %d", i)
		require.Equal(t, []string{"b", "a"}, e.Values, "pass %d", i)
	}
}

func TestAlias_Interfaces(t *testing.T) {
	col := Alias(new(ColStr), "SimpleAggregateFunction(anyLast, String)")
	require.Equal(t, ColumnType("SimpleAggregateFunction(anyLast, String)"), col.Type())

	// Wrapped column without the optional interfaces: no-op.
	require.NoError(t, col.(Inferable).Infer("SimpleAggregateFunction(anyLast, String)"))
	require.NoError(t, col.(Preparable).Prepare())
	var b Buffer
	col.(StateEncoder).EncodeState(&b)
	require.Empty(t, b.Buf)
	require.NoError(t, col.(StateDecoder).DecodeState(NewReader(bytes.NewReader(nil))))

	// Wrapped column with them: forwarded.
	e := new(ColEnum)
	col = Wrap(e)
	require.Error(t, col.(Inferable).Infer("String"), "Infer is forwarded to ColEnum")
}
