package proto

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/internal/gold"
)

func TestColTuple_Rows(t *testing.T) {
	require.Equal(t, 0, ColTuple(nil).Rows())
}

func TestColTuple_DecodeColumn(t *testing.T) {
	const rows = 50
	var (
		dataStr ColStr
		dataInt ColInt64
	)
	for i := 0; i < rows; i++ {
		dataStr.Append(fmt.Sprintf("<%d>", i))
		dataInt = append(dataInt, int64(i))
	}

	data := ColTuple{&dataStr, &dataInt}

	var buf Buffer
	data.EncodeColumn(&buf)
	t.Run("Golden", func(t *testing.T) {
		gold.Bytes(t, buf.Buf, "col_tuple_str_int64")
	})
	t.Run("Ok", func(t *testing.T) {
		br := bytes.NewReader(buf.Buf)
		r := NewReader(br)

		dec := ColTuple{new(ColStr), new(ColInt64)}
		require.NoError(t, dec.DecodeColumn(r, rows))
		require.Equal(t, data, dec)
		require.Equal(t, rows, dec.Rows())
		dec.Reset()
		require.Equal(t, 0, dec.Rows())
		require.Equal(t, ColumnType("Tuple(String, Int64)"), dec.Type())
	})
	t.Run("EOF", func(t *testing.T) {
		r := NewReader(bytes.NewReader(nil))

		dec := ColTuple{new(ColStr), new(ColInt64)}
		require.ErrorIs(t, dec.DecodeColumn(r, rows), io.EOF)
	})
	t.Run("NoShortRead", func(t *testing.T) {
		dec := ColTuple{new(ColStr), new(ColInt64)}
		requireNoShortRead(t, buf.Buf, colAware(&dec, rows))
	})
}

func TestColTuple_DecodeColumn_Named(t *testing.T) {
	const rows = 50
	var (
		dataStr ColStr
		dataInt ColInt64
	)
	for i := 0; i < rows; i++ {
		dataStr.Append(fmt.Sprintf("<%d>", i))
		dataInt = append(dataInt, int64(i))
	}

	data := ColTuple{
		ColNamed[string]{Name: "strings", ColumnOf: &dataStr},
		ColNamed[int64]{Name: "ints", ColumnOf: &dataInt},
	}

	var buf Buffer
	data.EncodeColumn(&buf)
	t.Run("Golden", func(t *testing.T) {
		gold.Bytes(t, buf.Buf, "col_tuple_named_str_int64")
	})
	t.Run("Ok", func(t *testing.T) {
		br := bytes.NewReader(buf.Buf)
		r := NewReader(br)
		dec := ColTuple{
			ColNamed[string]{Name: "strings", ColumnOf: new(ColStr)},
			ColNamed[int64]{Name: "ints", ColumnOf: new(ColInt64)},
		}
		require.NoError(t, dec.DecodeColumn(r, rows))
		require.Equal(t, data, dec)
		require.Equal(t, rows, dec.Rows())
		dec.Reset()
		require.Equal(t, 0, dec.Rows())
		require.Equal(t, ColumnType("Tuple(strings String, ints Int64)"), dec.Type())
	})
	t.Run("EOF", func(t *testing.T) {
		r := NewReader(bytes.NewReader(nil))
		dec := ColTuple{
			ColNamed[string]{Name: "strings", ColumnOf: new(ColStr)},
			ColNamed[int64]{Name: "ints", ColumnOf: new(ColInt64)},
		}
		require.ErrorIs(t, dec.DecodeColumn(r, rows), io.EOF)
	})
	t.Run("NoShortRead", func(t *testing.T) {
		dec := ColTuple{
			ColNamed[string]{Name: "strings", ColumnOf: new(ColStr)},
			ColNamed[int64]{Name: "ints", ColumnOf: new(ColInt64)},
		}
		requireNoShortRead(t, buf.Buf, colAware(&dec, rows))
	})
}

func BenchmarkColTuple_DecodeColumn(b *testing.B) {
	const rows = 50_000

	elems := make([]ColUInt8, 3)
	for i := 0; i < rows; i++ {
		for j := range elems {
			elems[j] = append(elems[j], uint8(i))
		}
	}

	var data ColTuple
	for _, c := range elems {
		data = append(data, &c)
	}

	var buf Buffer
	data.EncodeColumn(&buf)

	br := bytes.NewReader(buf.Buf)
	r := NewReader(br)

	var dec ColTuple
	for range elems {
		dec = append(dec, new(ColUInt8))
	}
	if err := dec.DecodeColumn(r, rows); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(buf.Buf)))
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		br.Reset(buf.Buf)
		r.raw.Reset(br)
		dec.Reset()

		if err := dec.DecodeColumn(r, rows); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkColTuple_EncodeColumn(b *testing.B) {
	const rows = 50_000

	elems := make([]ColUInt8, 3)
	for i := 0; i < rows; i++ {
		for j := range elems {
			elems[j] = append(elems[j], uint8(i))
		}
	}

	var data ColTuple
	for _, c := range elems {
		data = append(data, &c)
	}

	var buf Buffer
	data.EncodeColumn(&buf)

	b.SetBytes(int64(len(buf.Buf)))
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		buf.Reset()
		data.EncodeColumn(&buf)
	}
}

func TestColTuple_Infer(t *testing.T) {
	t.Run("Positional", func(t *testing.T) {
		dt := new(ColDateTime)
		e := new(ColEnum)
		v := &ColVariant{Elements: []Column{new(ColInt64), new(ColStr)}}
		c := ColTuple{dt, e, new(ColStr), v}

		const typ = ColumnType("Tuple(DateTime('Europe/Berlin'), Enum8('a' = 1, 'b' = 2), String, Variant(Int64, String))")
		require.NoError(t, c.Infer(typ))
		require.NotNil(t, dt.Location)
		require.Equal(t, "Europe/Berlin", dt.Location.String())
		require.Equal(t, ColumnType("Enum8('a' = 1, 'b' = 2)"), e.Type())
		require.False(t, typ.Conflicts(c.Type()))
	})
	t.Run("CountMismatch", func(t *testing.T) {
		c := ColTuple{new(ColStr), new(ColInt64)}
		require.Error(t, c.Infer("Tuple(String)"))
		require.Error(t, c.Infer("Tuple(String, Int64, UInt8)"))
	})
	t.Run("InnerError", func(t *testing.T) {
		c := ColTuple{new(ColStr), new(ColEnum)}
		require.Error(t, c.Infer("Tuple(String, Int64)"))
	})
	t.Run("Named", func(t *testing.T) {
		dt := new(ColDateTime)
		e := new(ColEnum)
		c := ColTuple{
			Named[time.Time](dt, "ts"),
			Named[string](e, "kind"),
			Named[string](new(ColStr), "s"),
		}

		const typ = ColumnType("Tuple(ts DateTime('Europe/Berlin'), kind Enum8('a' = 1, 'b' = 2), s String)")
		require.NoError(t, c.Infer(typ))
		require.NotNil(t, dt.Location)
		require.Equal(t, "Europe/Berlin", dt.Location.String())
		require.Equal(t, ColumnType("Enum8('a' = 1, 'b' = 2)"), e.Type())
		require.Equal(t, typ, c.Type())
	})
}
