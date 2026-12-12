package proto

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/internal/gold"
)

// testVariantInt64Str returns Variant(Int64, String) with rows 42, "foo", NULL, 100.
func testVariantInt64Str() *ColVariant {
	v := new(ColVariant)
	i64 := AddVariant(v, new(ColInt64))
	str := AddVariant(v, new(ColStr))

	i64.Append(42)
	str.Append("foo")
	v.Append(VariantNull)
	i64.Append(100)

	return v
}

func encodeVariant(c *ColVariant) []byte {
	var b Buffer
	c.EncodeState(&b)
	c.EncodeColumn(&b)

	return b.Buf
}

func decodeVariant(c *ColVariant, buf []byte, rows int) error {
	r := NewReader(bytes.NewReader(buf))
	if err := c.DecodeState(r); err != nil {
		return err
	}

	return c.DecodeColumn(r, rows)
}

func newVariantInt64Str() *ColVariant {
	return &ColVariant{Elements: []Column{new(ColInt64), new(ColStr)}}
}

func requireVariantInt64Str(t *testing.T, v *ColVariant) {
	t.Helper()

	i64 := VariantElement[int64]{Data: v.Elements[0].(*ColInt64), D: 0, V: v}
	str := VariantElement[string]{Data: v.Elements[1].(*ColStr), D: 1, V: v}

	require.Equal(t, 4, v.Rows())
	require.Equal(t, []VariantDiscr{0, 1, VariantNull, 0}, []VariantDiscr{v.Row(0), v.Row(1), v.Row(2), v.Row(3)})
	require.Equal(t, []int{0, 0, -1, 1}, []int{v.RowOffset(0), v.RowOffset(1), v.RowOffset(2), v.RowOffset(3)})
	require.Equal(t, int64(42), i64.Row(0))
	require.Equal(t, "foo", str.Row(1))
	require.Equal(t, int64(100), i64.Row(3))
}

func TestColVariant(t *testing.T) {
	data := testVariantInt64Str()
	require.NoError(t, data.Prepare())
	require.Equal(t, ColumnType("Variant(Int64, String)"), data.Type())
	requireVariantInt64Str(t, data)

	buf := encodeVariant(data)

	t.Run("Golden", func(t *testing.T) {
		gold.Bytes(t, buf, "col_variant_of_int64_str")
	})
	t.Run("Layout", func(t *testing.T) {
		var exp Buffer
		exp.PutUInt64(0)
		exp.PutRaw([]byte{0, 1, 255, 0})
		ColInt64{42, 100}.EncodeColumn(&exp)
		var s ColStr
		s.Append("foo")
		s.EncodeColumn(&exp)

		require.Equal(t, exp.Buf, buf)
	})
	t.Run("Ok", func(t *testing.T) {
		dec := newVariantInt64Str()
		require.NoError(t, decodeVariant(dec, buf, data.Rows()))
		requireVariantInt64Str(t, dec)
		require.Equal(t, data.Type(), dec.Type())
		require.Equal(t, buf, encodeVariant(dec))

		dec.Reset()
		require.Equal(t, 0, dec.Rows())
		require.Equal(t, 0, dec.Elements[0].Rows())
		require.Equal(t, 0, dec.Elements[1].Rows())
	})
	t.Run("ZeroRows", func(t *testing.T) {
		dec := newVariantInt64Str()
		require.NoError(t, dec.DecodeColumn(NewReader(bytes.NewReader(nil)), 0))
		require.Equal(t, 0, dec.Rows())
	})
	t.Run("EOF", func(t *testing.T) {
		r := NewReader(bytes.NewReader(nil))
		dec := newVariantInt64Str()
		require.ErrorIs(t, dec.DecodeColumn(r, data.Rows()), io.EOF)
	})
	t.Run("NoShortRead", func(t *testing.T) {
		var b Buffer
		data.EncodeColumn(&b)
		dec := newVariantInt64Str()
		requireNoShortRead(t, b.Buf, colAware(dec, data.Rows()))
	})
	t.Run("WriteColumn", checkWriteColumn(data))
}

func TestColVariant_Element(t *testing.T) {
	v := new(ColVariant)
	i64 := AddVariant(v, new(ColInt64))
	str := AddVariant(v, new(ColStr))

	require.Equal(t, VariantDiscr(0), i64.D)
	require.Equal(t, VariantDiscr(1), str.D)
	require.Len(t, v.Elements, 2)

	str.AppendArr([]string{"a", "b"})
	v.Append(VariantNull)
	i64.AppendArr([]int64{1, 2, 3})
	str.Append("c")

	require.NoError(t, v.Prepare())
	require.Equal(t, 7, v.Rows())
	require.Equal(t, 3, v.Elements[0].Rows())
	require.Equal(t, 3, v.Elements[1].Rows())

	require.Equal(t, "a", str.Row(0))
	require.Equal(t, "b", str.Row(1))
	require.Equal(t, -1, v.RowOffset(2))
	require.Equal(t, VariantNull, v.Row(2))
	require.Equal(t, int64(1), i64.Row(3))
	require.Equal(t, int64(3), i64.Row(5))
	require.Equal(t, 2, v.RowOffset(5))
	require.Equal(t, "c", str.Row(6))
	require.Equal(t, 2, v.RowOffset(6))

	require.Panics(t, func() { i64.Row(0) })
	require.Panics(t, func() { str.Row(3) })
	require.Panics(t, func() { str.Row(2) })
}

func TestColVariant_AppendArr(t *testing.T) {
	v := newVariantInt64Str()
	v.AppendArr([]VariantDiscr{1, VariantNull, 0})
	v.Elements[0].(*ColInt64).Append(5)
	v.Elements[1].(*ColStr).Append("x")

	require.NoError(t, v.Prepare())
	require.Equal(t, 3, v.Rows())
	require.Equal(t, []int{0, -1, 0}, []int{v.RowOffset(0), v.RowOffset(1), v.RowOffset(2)})
	require.Equal(t, VariantDiscr(1), v.Row(0))
}

func TestColVariant_Reset(t *testing.T) {
	// First block: 3 Int64 rows, second block: 1 String and 1 NULL.
	first := new(ColVariant)
	i64 := AddVariant(first, new(ColInt64))
	AddVariant(first, new(ColStr))
	i64.AppendArr([]int64{1, 2, 3})

	second := new(ColVariant)
	AddVariant(second, new(ColInt64))
	str := AddVariant(second, new(ColStr))
	second.Append(VariantNull)
	str.Append("x")

	dec := newVariantInt64Str()
	require.NoError(t, decodeVariant(dec, encodeVariant(first), first.Rows()))
	require.Equal(t, 3, dec.Rows())
	require.Equal(t, 2, dec.RowOffset(2))

	dec.Reset()
	require.NoError(t, decodeVariant(dec, encodeVariant(second), second.Rows()))
	require.Equal(t, 2, dec.Rows())
	require.Equal(t, []int{-1, 0}, []int{dec.RowOffset(0), dec.RowOffset(1)})
	require.Equal(t, 0, dec.Elements[0].Rows())
	require.Equal(t, 1, dec.Elements[1].Rows())
	require.Equal(t, "x", VariantElement[string]{Data: dec.Elements[1].(*ColStr), D: 1, V: dec}.Row(1))

	// Reuse for writing after Reset.
	first.Reset()
	require.Equal(t, 0, first.Rows())
	i64.Append(7)
	require.NoError(t, first.Prepare())
	require.Equal(t, 0, first.RowOffset(0))
	require.Equal(t, int64(7), i64.Row(0))
}

func TestColVariant_State(t *testing.T) {
	t.Run("Basic", func(t *testing.T) {
		var b Buffer
		newVariantInt64Str().EncodeState(&b)
		require.Equal(t, make([]byte, 8), b.Buf)

		require.NoError(t, newVariantInt64Str().DecodeState(NewReader(bytes.NewReader(b.Buf))))
	})
	t.Run("ElementState", func(t *testing.T) {
		v := &ColVariant{Elements: []Column{new(ColStr).LowCardinality()}}

		var b Buffer
		v.EncodeState(&b)
		require.Len(t, b.Buf, 16)

		dec := &ColVariant{Elements: []Column{new(ColStr).LowCardinality()}}
		require.NoError(t, dec.DecodeState(NewReader(bytes.NewReader(b.Buf))))
	})
	t.Run("UnknownMode", func(t *testing.T) {
		var b Buffer
		b.PutUInt64(1)
		require.Error(t, newVariantInt64Str().DecodeState(NewReader(bytes.NewReader(b.Buf))))
	})
	t.Run("EOF", func(t *testing.T) {
		require.ErrorIs(t, newVariantInt64Str().DecodeState(NewReader(bytes.NewReader(nil))), io.EOF)
		require.Error(t, newVariantInt64Str().DecodeState(NewReader(bytes.NewReader([]byte{0, 0, 0}))))
	})
	t.Run("ElementEOF", func(t *testing.T) {
		dec := &ColVariant{Elements: []Column{new(ColStr).LowCardinality()}}
		require.Error(t, dec.DecodeState(NewReader(bytes.NewReader(make([]byte, 8)))))
	})
}

func TestColVariant_Prepare(t *testing.T) {
	t.Run("Ok", func(t *testing.T) {
		require.NoError(t, testVariantInt64Str().Prepare())
		require.NoError(t, new(ColVariant).Prepare())
		require.NoError(t, newVariantInt64Str().Prepare())
	})
	t.Run("OrderNotChecked", func(t *testing.T) {
		require.NoError(t, (&ColVariant{Elements: []Column{new(ColStr), new(ColInt64)}}).Prepare())
		require.NoError(t, (&ColVariant{Elements: []Column{new(ColInt64), new(ColInt64)}}).Prepare())
	})
	t.Run("TooMany", func(t *testing.T) {
		v := new(ColVariant)
		for range 256 {
			v.Elements = append(v.Elements, new(ColInt64))
		}
		require.Error(t, v.Prepare())
	})
	t.Run("MissingValue", func(t *testing.T) {
		v := testVariantInt64Str()
		v.Append(1)
		require.Error(t, v.Prepare())
	})
	t.Run("ExtraValue", func(t *testing.T) {
		v := testVariantInt64Str()
		v.Elements[0].(*ColInt64).Append(1)
		require.Error(t, v.Prepare())
	})
	t.Run("LowCardinality", func(t *testing.T) {
		v := new(ColVariant)
		i64 := AddVariant(v, new(ColInt64))
		lc := AddVariant(v, new(ColStr).LowCardinality())
		require.Equal(t, ColumnType("Variant(Int64, LowCardinality(String))"), v.Type())

		lc.AppendArr([]string{"foo", "bar", "foo"})
		v.Append(VariantNull)
		i64.Append(1)
		require.NoError(t, v.Prepare())

		buf := encodeVariant(v)

		dec := &ColVariant{Elements: []Column{new(ColInt64), new(ColStr).LowCardinality()}}
		require.NoError(t, decodeVariant(dec, buf, v.Rows()))

		dlc := VariantElement[string]{Data: dec.Elements[1].(*ColLowCardinality[string]), D: 1, V: dec}
		di64 := VariantElement[int64]{Data: dec.Elements[0].(*ColInt64), D: 0, V: dec}
		require.Equal(t, 5, dec.Rows())
		require.Equal(t, "foo", dlc.Row(0))
		require.Equal(t, "bar", dlc.Row(1))
		require.Equal(t, "foo", dlc.Row(2))
		require.Equal(t, VariantNull, dec.Row(3))
		require.Equal(t, int64(1), di64.Row(4))
	})
	t.Run("ElementError", func(t *testing.T) {
		e := new(ColEnum)
		require.NoError(t, e.Infer("Enum8('a' = 1)"))

		v := new(ColVariant)
		AddVariant(v, e).Append("unknown")
		require.Error(t, v.Prepare())
	})
}

func TestColVariant_Infer(t *testing.T) {
	t.Run("Ok", func(t *testing.T) {
		v := newVariantInt64Str()
		require.NoError(t, v.Infer("Variant(Int64, String)"))
	})
	t.Run("CountMismatch", func(t *testing.T) {
		require.Error(t, newVariantInt64Str().Infer("Variant(Int64)"))
		require.Error(t, newVariantInt64Str().Infer("Variant(Int64, String, UInt8)"))
		require.Error(t, newVariantInt64Str().Infer("Int64"))
	})
	t.Run("Conflict", func(t *testing.T) {
		v := newVariantInt64Str()
		err := v.Infer("Variant(Int64, UInt8)")
		require.Error(t, err)
		require.Contains(t, err.Error(), "[1]: UInt8 expected, got String")
	})
	t.Run("Inner", func(t *testing.T) {
		const typ = ColumnType("Variant(DateTime('Europe/Berlin'), Enum8('a' = 1, 'c' = 2), String)")

		dt := new(ColDateTime)
		e := new(ColEnum)
		v := &ColVariant{Elements: []Column{dt, e, new(ColStr)}}
		require.NoError(t, v.Infer(typ))

		require.NotNil(t, dt.Location)
		require.Equal(t, "Europe/Berlin", dt.Location.String())
		require.Equal(t, ColumnType("Enum8('a' = 1, 'c' = 2)"), e.Type())
		require.False(t, typ.Conflicts(v.Type()))

		e.Append("c")
		v.Append(1)
		require.NoError(t, v.Prepare())
	})
	t.Run("InnerError", func(t *testing.T) {
		v := &ColVariant{Elements: []Column{new(ColDateTime), new(ColStr)}}
		require.Error(t, v.Infer("Variant(DateTime('Bad/Zone'), String)"))
	})
}

func TestColVariant_InvalidDiscr(t *testing.T) {
	var b Buffer
	b.PutRaw([]byte{0, 2})
	ColInt64{1}.EncodeColumn(&b)

	dec := newVariantInt64Str()
	require.Error(t, dec.DecodeColumn(NewReader(bytes.NewReader(b.Buf)), 2))
}

func TestColVariant_Array(t *testing.T) {
	v := new(ColVariant)
	i64 := AddVariant(v, new(ColInt64))
	str := AddVariant(v, new(ColStr))

	arr := v.Array()
	require.Equal(t, ColumnType("Array(Variant(Int64, String))"), arr.Type())

	// [[1, "a"], [], [NULL], ["b", 2, 3]]
	arr.Append([]VariantDiscr{0, 1})
	arr.Append(nil)
	arr.Append([]VariantDiscr{VariantNull})
	arr.Append([]VariantDiscr{1, 0, 0})
	i64.Data.AppendArr([]int64{1, 2, 3})
	str.Data.AppendArr([]string{"a", "b"})

	require.NoError(t, arr.Prepare())
	require.Equal(t, 4, arr.Rows())

	var b Buffer
	arr.EncodeState(&b)
	arr.EncodeColumn(&b)

	dv := newVariantInt64Str()
	dec := dv.Array()
	r := NewReader(bytes.NewReader(b.Buf))
	require.NoError(t, dec.DecodeState(r))
	require.NoError(t, dec.DecodeColumn(r, arr.Rows()))

	require.Equal(t, 4, dec.Rows())
	require.Equal(t, [][]VariantDiscr{{0, 1}, nil, {VariantNull}, {1, 0, 0}}, [][]VariantDiscr{
		dec.Row(0), dec.Row(1), dec.Row(2), dec.Row(3),
	})

	di64 := VariantElement[int64]{Data: dv.Elements[0].(*ColInt64), D: 0, V: dv}
	dstr := VariantElement[string]{Data: dv.Elements[1].(*ColStr), D: 1, V: dv}
	require.Equal(t, int64(1), di64.Row(0))
	require.Equal(t, "a", dstr.Row(1))
	require.Equal(t, "b", dstr.Row(3))
	require.Equal(t, int64(2), di64.Row(4))
	require.Equal(t, int64(3), di64.Row(5))

	t.Run("WriteColumn", checkWriteColumn(arr))
}

func TestColVariant_AppendOutOfRange(t *testing.T) {
	t.Run("Prepare", func(t *testing.T) {
		v := testVariantInt64Str()
		require.NotPanics(t, func() { v.Append(2) })
		require.Equal(t, 5, v.Rows())
		require.Equal(t, VariantDiscr(2), v.Row(4))

		err := v.Prepare()
		require.Error(t, err)
		require.Contains(t, err.Error(), "discriminator 2 of 2 variants")
	})
	t.Run("Far", func(t *testing.T) {
		v := newVariantInt64Str()
		require.NotPanics(t, func() { v.Append(254) })
		require.Error(t, v.Prepare())
	})
	t.Run("NoElements", func(t *testing.T) {
		v := new(ColVariant)
		v.Append(0)
		require.Error(t, v.Prepare())
	})
	t.Run("MixedNull", func(t *testing.T) {
		v := newVariantInt64Str()
		v.AppendArr([]VariantDiscr{VariantNull, 3, VariantNull})
		require.Equal(t, []int{-1, 0, -1}, []int{v.RowOffset(0), v.RowOffset(1), v.RowOffset(2)})
		require.Error(t, v.Prepare())
	})
	t.Run("Reset", func(t *testing.T) {
		v := newVariantInt64Str()
		v.Append(5)
		require.Error(t, v.Prepare())

		v.Reset()
		v.Append(VariantNull)
		require.NoError(t, v.Prepare())
	})
}

func TestColVariant_Allocs(t *testing.T) {
	const rows = 1000

	v := new(ColVariant)
	ints := AddVariant(v, new(ColInt64))
	strs := AddVariant(v, new(ColStr))

	fill := func() {
		v.Reset()

		for i := range rows {
			switch i % 3 {
			case 0:
				ints.Append(int64(i))
			case 1:
				strs.Append("foo")
			default:
				v.Append(VariantNull)
			}
		}
	}

	fill()

	require.Equal(t, 0.0, testing.AllocsPerRun(10, fill), "append")

	require.NoError(t, v.Prepare())
	require.Equal(t, 0.0, testing.AllocsPerRun(10, func() {
		if err := v.Prepare(); err != nil {
			t.Fatal(err)
		}
	}), "prepare")

	var buf Buffer
	encode := func() {
		buf.Reset()
		v.EncodeState(&buf)
		v.EncodeColumn(&buf)
	}

	encode()
	require.Equal(t, 0.0, testing.AllocsPerRun(10, encode), "encode")

	dec := newVariantInt64Str()
	br := bytes.NewReader(buf.Buf)
	r := NewReader(br)
	decode := func() {
		br.Reset(buf.Buf)
		r.raw.Reset(br)
		dec.Reset()

		if err := dec.DecodeState(r); err != nil {
			t.Fatal(err)
		}
		if err := dec.DecodeColumn(r, rows); err != nil {
			t.Fatal(err)
		}
	}

	decode()
	require.Equal(t, rows, dec.Rows())
	require.Equal(t, 0.0, testing.AllocsPerRun(10, decode), "decode")

	require.NoError(t, dec.Infer("Variant(Int64, String)"))
	require.Equal(t, 0.0, testing.AllocsPerRun(10, func() {
		if err := dec.Infer("Variant(Int64, String)"); err != nil {
			t.Fatal(err)
		}
	}), "infer")

	var (
		a ColumnType = "Variant(Int64, String)"
		b ColumnType = "Variant(Int64, UInt8)"
	)
	require.Equal(t, 0.0, testing.AllocsPerRun(10, func() {
		if a.Conflicts(a) {
			t.Fatal("conflict")
		}
	}), "conflicts same")
	for _, p := range [][2]ColumnType{
		{a, b},
		{a, "Variant(Int64)"},
		{"Variant(Decimal(9, 2), String)", "Variant(Decimal32, String)"},
		{a, "Variant(Int64,String)"},
	} {
		require.Equal(t, 0.0, testing.AllocsPerRun(10, func() { _ = p[0].Conflicts(p[1]) }), "conflicts %s ~ %s", p[0], p[1])
	}

	dints := VariantElement[int64]{Data: dec.Elements[0].(*ColInt64), D: 0, V: dec}
	dstrs := VariantElement[string]{Data: dec.Elements[1].(*ColStr), D: 1, V: dec}
	var n int
	read := func() {
		n = 0

		for i := range dec.Rows() {
			switch dec.Row(i) {
			case dints.D:
				n += int(dints.Row(i))
			case dstrs.D:
				// ColStr.Row allocates a string, RowBytes does not.
				n += len(dstrs.Data.(*ColStr).RowBytes(dec.RowOffset(i)))
			}
		}
	}
	read()
	require.Equal(t, 0.0, testing.AllocsPerRun(10, read), "read")
	require.NotZero(t, n)

	require.Equal(t, float64(rows/3), testing.AllocsPerRun(10, func() {
		for i := range dec.Rows() {
			if dec.Row(i) == dstrs.D {
				_ = dstrs.Row(i)
			}
		}
	}), "read strings")

	require.Equal(t, 1.0, testing.AllocsPerRun(10, func() { _ = v.Type() }), "type")
}

func benchVariant(rows int) *ColVariant {
	v := new(ColVariant)
	ints := AddVariant(v, new(ColInt64))
	strs := AddVariant(v, new(ColStr))

	for i := range rows {
		switch i % 3 {
		case 0:
			ints.Append(int64(i))
		case 1:
			strs.Append("ClickHouse не тормозит")
		default:
			v.Append(VariantNull)
		}
	}

	return v
}

func BenchmarkColVariant_EncodeColumn(b *testing.B) {
	const rows = 1_000
	data := benchVariant(rows)

	var buf Buffer
	data.EncodeColumn(&buf)

	b.SetBytes(int64(len(buf.Buf)))
	b.ResetTimer()
	b.ReportAllocs()

	for range b.N {
		buf.Reset()
		data.EncodeColumn(&buf)
	}
}

func BenchmarkColVariant_DecodeColumn(b *testing.B) {
	const rows = 1_000
	data := benchVariant(rows)

	var buf Buffer
	data.EncodeColumn(&buf)

	br := bytes.NewReader(buf.Buf)
	r := NewReader(br)

	dec := newVariantInt64Str()
	if err := dec.DecodeColumn(r, rows); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(len(buf.Buf)))
	b.ResetTimer()
	b.ReportAllocs()

	for range b.N {
		br.Reset(buf.Buf)
		r.raw.Reset(br)
		dec.Reset()

		if err := dec.DecodeColumn(r, rows); err != nil {
			b.Fatal(err)
		}
	}
}

func variantStrBlock(ds []VariantDiscr, strs ...string) []byte {
	var b Buffer
	for _, d := range ds {
		b.PutByte(byte(d))
	}

	var c ColStr
	c.AppendArr(strs)
	c.EncodeColumn(&b)

	return b.Buf
}

func TestColVariant_DecodeColumnInvalid(t *testing.T) {
	decode := func(v *ColVariant, buf []byte, rows int) error {
		return v.DecodeColumn(NewReader(bytes.NewReader(buf)), rows)
	}

	v := &ColVariant{Elements: []Column{new(ColStr)}}
	str := VariantElement[string]{Data: v.Elements[0].(*ColStr), D: 0, V: v}

	require.NoError(t, decode(v, variantStrBlock([]VariantDiscr{0, VariantNull, 0}, "a", "b"), 3))
	require.Equal(t, 3, v.Rows())

	err := decode(v, variantStrBlock([]VariantDiscr{0, 5, VariantNull}, "x"), 3)
	require.Error(t, err)
	require.Contains(t, err.Error(), "discriminator 5 of 1 variants")
	require.Equal(t, 0, v.Rows())
	require.NotPanics(t, func() {
		_ = v.Type()
		_ = v.Array().Rows()

		var b Buffer
		v.EncodeState(&b)
		v.EncodeColumn(&b)
	})

	v.Reset()
	require.NoError(t, v.Prepare())
	require.NoError(t, decode(v, variantStrBlock([]VariantDiscr{VariantNull, 0}, "c"), 2))
	require.Equal(t, 2, v.Rows())
	require.Equal(t, 1, v.Elements[0].Rows())
	require.Equal(t, []int{-1, 0}, []int{v.RowOffset(0), v.RowOffset(1)})
	require.Equal(t, "c", str.Row(1))

	t.Run("Fresh", func(t *testing.T) {
		v := newVariantInt64Str()
		require.Error(t, decode(v, []byte{0, 2}, 2))
		require.Equal(t, 0, v.Rows())

		v.Reset()
		require.NoError(t, decodeVariant(v, encodeVariant(testVariantInt64Str()), 4))
		requireVariantInt64Str(t, v)
	})
}

func TestColVariant_DecodeColumnReplace(t *testing.T) {
	v := &ColVariant{Elements: []Column{new(ColStr)}}
	str := VariantElement[string]{Data: v.Elements[0].(*ColStr), D: 0, V: v}

	require.NoError(t, v.DecodeColumn(NewReader(bytes.NewReader(
		variantStrBlock([]VariantDiscr{0, VariantNull, 0}, "a", "b"),
	)), 3))
	require.Equal(t, 3, v.Rows())

	require.NoError(t, v.DecodeColumn(NewReader(bytes.NewReader(
		variantStrBlock([]VariantDiscr{VariantNull, 0, 0, VariantNull}, "c", "d"),
	)), 4))
	require.Equal(t, 4, v.Rows())
	require.Equal(t, 2, v.Elements[0].Rows())
	require.Equal(t, []VariantDiscr{VariantNull, 0, 0, VariantNull}, []VariantDiscr{v.Row(0), v.Row(1), v.Row(2), v.Row(3)})
	require.Equal(t, []int{-1, 0, 1, -1}, []int{v.RowOffset(0), v.RowOffset(1), v.RowOffset(2), v.RowOffset(3)})
	require.Equal(t, "c", str.Row(1))
	require.Equal(t, "d", str.Row(2))
}

func TestColVariant_DecodeColumnExtraRows(t *testing.T) {
	var b Buffer
	testVariantInt64Str().EncodeColumn(&b)

	v := newVariantInt64Str()
	v.Elements[1].(*ColStr).AppendArr([]string{"x", "y"})

	// ColStr replaces its rows on decode, so the extra values are dropped.
	var err error
	require.NotPanics(t, func() { err = v.DecodeColumn(NewReader(bytes.NewReader(b.Buf)), 4) })
	require.NoError(t, err)
	requireVariantInt64Str(t, v)
	require.Equal(t, 1, v.Elements[1].Rows())
}

func TestColVariant_DecodeColumnReplaceElements(t *testing.T) {
	type block struct {
		arrs [][]int8
		ints []int64
		strs []string
		ds   []VariantDiscr
	}

	newCol := func() (*ColVariant, VariantElement[[]int8], VariantElement[int64], VariantElement[string]) {
		v := new(ColVariant)
		arrs := AddVariant[[]int8](v, new(ColInt8).Array())
		ints := AddVariant[int64](v, new(ColInt64))
		strs := AddVariant[string](v, new(ColStr))

		return v, arrs, ints, strs
	}

	encode := func(b block) []byte {
		src, arrs, ints, strs := newCol()

		var ai, ii, si int
		for _, d := range b.ds {
			switch d {
			case arrs.D:
				arrs.Append(b.arrs[ai])
				ai++
			case ints.D:
				ints.Append(b.ints[ii])
				ii++
			case strs.D:
				strs.Append(b.strs[si])
				si++
			default:
				src.Append(d)
			}
		}
		require.NoError(t, src.Prepare())

		var buf Buffer
		src.EncodeColumn(&buf)

		return buf.Buf
	}

	first := block{
		arrs: [][]int8{{1, 2}, {3}},
		ints: []int64{10, 20, 30},
		strs: []string{"a", "b"},
		ds:   []VariantDiscr{1, 0, 2, 1, VariantNull, 0, 2, 1},
	}
	second := block{
		arrs: [][]int8{{}, {7, 8, 9}},
		ints: []int64{-5},
		strs: []string{"z"},
		ds:   []VariantDiscr{VariantNull, 0, 2, 0, 1},
	}

	dec, arrs, ints, strs := newCol()
	decode := func(buf []byte, rows int) error {
		return dec.DecodeColumn(NewReader(bytes.NewReader(buf)), rows)
	}

	require.NoError(t, decode(encode(first), len(first.ds)))
	require.Equal(t, len(first.ds), dec.Rows())

	require.NoError(t, decode(encode(second), len(second.ds)))
	require.Equal(t, len(second.ds), dec.Rows())

	var gotDs []VariantDiscr
	var gotOffs []int
	for i := 0; i < dec.Rows(); i++ {
		gotDs = append(gotDs, dec.Row(i))
		gotOffs = append(gotOffs, dec.RowOffset(i))
	}
	require.Equal(t, second.ds, gotDs)
	require.Equal(t, []int{-1, 0, 0, 1, 0}, gotOffs)

	require.Equal(t, 2, dec.Elements[0].Rows())
	require.Equal(t, 1, dec.Elements[1].Rows())
	require.Equal(t, 1, dec.Elements[2].Rows())

	require.Empty(t, arrs.Row(1))
	require.Equal(t, "z", strs.Row(2))
	require.Equal(t, []int8{7, 8, 9}, arrs.Row(3))
	require.Equal(t, int64(-5), ints.Row(4))

	t.Run("ZeroRows", func(t *testing.T) {
		require.NoError(t, decode(nil, 0))
		require.Equal(t, 0, dec.Rows())
		for i, e := range dec.Elements {
			require.Equal(t, 0, e.Rows(), "[%d]", i)
		}
		require.Empty(t, dec.Elements[0].(*ColArr[int8]).Offsets)
	})
}

func TestColVariant_ServerOrder(t *testing.T) {
	const typ = ColumnType("Variant(Decimal(18, 2), Decimal(9, 2))")

	t.Run("Ok", func(t *testing.T) {
		v := new(ColVariant)
		d64 := AddVariant[Decimal64](v, new(ColDecimal64))
		d32 := AddVariant[Decimal32](v, new(ColDecimal32))
		require.NoError(t, v.Infer(typ))

		d64.Append(123456)
		d32.Append(-150)
		v.Append(VariantNull)
		require.NoError(t, v.Prepare())
	})
	t.Run("Auto", func(t *testing.T) {
		var c ColAuto
		require.NoError(t, c.Infer(typ))

		v, ok := c.Data.(*ColVariant)
		require.True(t, ok, "%T", c.Data)
		require.IsType(t, new(ColDecimal64), v.Elements[0])
		require.IsType(t, new(ColDecimal32), v.Elements[1])

		VariantElement[Decimal64]{Data: v.Elements[0].(*ColDecimal64), D: 0, V: v}.Append(1)
		VariantElement[Decimal32]{Data: v.Elements[1].(*ColDecimal32), D: 1, V: v}.Append(2)
		require.NoError(t, c.Prepare())
	})
	t.Run("Swapped", func(t *testing.T) {
		v := &ColVariant{Elements: []Column{new(ColDecimal32), new(ColDecimal64)}}
		require.Error(t, v.Infer(typ))
	})
}
