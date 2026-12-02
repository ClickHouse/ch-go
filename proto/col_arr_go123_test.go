//go:build go1.23

package proto

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColArrRange(t *testing.T) {
	var (
		enc      = new(ColStr).Array()
		expected = [][]string{
			{"foo", "bar", "foo", "foo", "baz"},
			{"foo", "baz"},
		}
	)
	enc.AppendArr(expected)

	var buf Buffer
	enc.EncodeColumn(&buf)

	var (
		dec = new(ColStr).Array()
		got [][]string
	)
	require.NoError(t, dec.DecodeColumn(buf.Reader(), enc.Rows()))
	for rowIdx := range dec.Rows() {
		var row []string
		for e := range dec.RowRange(rowIdx) {
			row = append(row, e)
		}
		got = append(got, row)
	}
	require.Equal(t, expected, got)
}

func TestColArr_RowRange2(t *testing.T) {
	arr := new(ColStr).Array()
	arr.AppendArr([][]string{{"a", "b"}, {}, {"c"}, {"d", "e", "f"}})

	type pair struct {
		idx int
		v   string
	}
	collect := func(i int) (out []pair) {
		for idx, v := range arr.RowRange2(i) {
			out = append(out, pair{idx, v})
		}

		return out
	}

	require.Equal(t, []pair{{0, "a"}, {1, "b"}}, collect(0))
	require.Nil(t, collect(1))
	require.Equal(t, []pair{{2, "c"}}, collect(2))
	require.Equal(t, []pair{{3, "d"}, {4, "e"}, {5, "f"}}, collect(3))

	t.Run("Break", func(t *testing.T) {
		var got []int
		for idx := range arr.RowRange2(3) {
			got = append(got, idx)
			if idx == 4 {
				break
			}
		}
		require.Equal(t, []int{3, 4}, got)
	})
	t.Run("Variant", func(t *testing.T) {
		var v ColVariant
		ints := AddVariant(&v, new(ColInt64))
		strs := AddVariant(&v, new(ColStr))

		arr := v.Array()

		// [1, 'x'], [], [NULL, 2]
		ints.Append(1)
		strs.Append("x")
		arr.EndRow()
		arr.EndRow()
		v.Append(VariantNull)
		ints.Append(2)
		arr.EndRow()

		var got []string
		for i := range arr.Rows() {
			for idx, d := range arr.RowRange2(i) {
				switch d {
				case ints.D:
					got = append(got, fmt.Sprintf("%d:%d:int %d", i, idx, ints.Row(idx)))
				case strs.D:
					got = append(got, fmt.Sprintf("%d:%d:str %s", i, idx, strs.Row(idx)))
				case VariantNull:
					got = append(got, fmt.Sprintf("%d:%d:NULL", i, idx))
				}
			}
		}
		require.Equal(t, []string{"0:0:int 1", "0:1:str x", "2:2:NULL", "2:3:int 2"}, got)
	})
}
