package proto

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func FuzzColVariant_Decode(f *testing.F) {
	golden := encodeVariant(testVariantInt64Str())

	nested := new(ColVariant)
	arrs := AddVariant(nested, new(ColInt8).Array())
	lc := AddVariant(nested, new(ColStr).LowCardinality())
	arrs.Append([]int8{1, 2})
	lc.AppendArr([]string{"foo", "bar", "foo"})
	nested.Append(VariantNull)
	arrs.Append(nil)
	require.NoError(f, nested.Prepare())

	f.Add(golden, uint16(4), false)
	f.Add(encodeVariant(nested), uint16(nested.Rows()), true)

	f.Fuzz(func(t *testing.T, data []byte, rows uint16, isNested bool) {
		n := int(rows % 1024)

		// ColStr.DecodeColumn allocates the wire string length before reading
		// it, so a huge length is OOM, not an error. Skip such inputs.
		for i := range data {
			if l, _ := binary.Uvarint(data[i:]); l > 1<<24 {
				t.Skip()
			}
		}

		if !isNested {
			v := newVariantInt64Str()
			if decodeVariant(v, data, n) != nil {
				t.Skip()
			}

			ints := VariantElement[int64]{Data: v.Elements[0].(*ColInt64), D: 0, V: v}
			strs := VariantElement[string]{Data: v.Elements[1].(*ColStr), D: 1, V: v}
			checkVariantRows(t, v, func(i int) { _ = ints.Row(i) }, func(i int) { _ = strs.Row(i) })

			return
		}

		v := &ColVariant{Elements: []Column{new(ColInt8).Array(), new(ColStr).LowCardinality()}}
		if decodeVariant(v, data, n) != nil {
			t.Skip()
		}

		arr := v.Elements[0].(*ColArr[int8])
		arrs := VariantElement[[]int8]{Data: arr, D: 0, V: v}
		lc := VariantElement[string]{Data: v.Elements[1].(*ColLowCardinality[string]), D: 1, V: v}

		// ColArr.DecodeColumn checks only the last offset, so Row panics on
		// decreasing offsets. That is ColArr's problem, not Variant's.
		for i := 1; i < len(arr.Offsets); i++ {
			if arr.Offsets[i] < arr.Offsets[i-1] {
				t.Skip()
			}
		}

		checkVariantRows(t, v, func(i int) { _ = arrs.Row(i) }, func(i int) { _ = lc.Row(i) })
	})
}

func checkVariantRows(t *testing.T, v *ColVariant, rows ...func(i int)) {
	t.Helper()

	for i := range v.Rows() {
		d := v.Row(i)
		off := v.RowOffset(i)

		if d == VariantNull {
			require.Equal(t, -1, off, "row %d", i)
			continue
		}

		require.Less(t, int(d), len(v.Elements), "row %d", i)
		require.GreaterOrEqual(t, off, 0, "row %d", i)
		require.Less(t, off, v.Elements[d].Rows(), "row %d", i)

		rows[d](i)
	}
}

func FuzzColumnType_Elems(f *testing.F) {
	for _, s := range []string{
		"Variant(Int64, String)",
		"Tuple(`a, (b` Int64, \"c)\" String)",
		`Enum8('a, b' = 1, 'd\\', e' = 2)`,
		"Map(String, Array(Tuple(Int8, Variant(Int64, String))))",
		"Variant(",
		"Variant)(",
		"Variant('",
		`Variant(\`,
	} {
		f.Add(s, "Variant(Int64, String)")
	}

	f.Fuzz(func(t *testing.T, a, b string) {
		ca, cb := ColumnType(a), ColumnType(b)

		_ = ca.Elems()
		_ = cb.Elems()
		_ = ca.Conflicts(cb)
		_ = cb.Conflicts(ca)

		var v ColVariant
		_ = v.Infer(ca)
	})
}
