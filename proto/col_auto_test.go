package proto

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColAuto_Infer(t *testing.T) {
	for _, columnType := range []ColumnType{
		ColumnTypeString,
		ColumnTypeArray.Sub(ColumnTypeString),
		ColumnTypeArray.Sub(ColumnTypeLowCardinality.Sub(ColumnTypeString)),
		ColumnTypeDate,
		ColumnTypeDate32,
		ColumnTypeInt8,
		ColumnTypeInt16,
		ColumnTypeArray.Sub(ColumnTypeInt16),
		ColumnTypeNullable.Sub(ColumnTypeInt16),
		ColumnTypeInt32,
		ColumnTypeInt64,
		ColumnTypeInt128,
		ColumnTypeInt256,
		ColumnTypeUInt8,
		ColumnTypeUInt16,
		ColumnTypeUInt32,
		ColumnTypeUInt64,
		ColumnTypeUInt128,
		ColumnTypeUInt256,
		ColumnTypeFloat32,
		ColumnTypeFloat64,
		ColumnTypeIPv4,
		ColumnTypeIPv6,
		ColumnTypeLowCardinality.Sub(ColumnTypeString),
		ColumnTypeDateTime.Sub("Europe/Berlin"),
		ColumnTypeDateTime64.Sub("9"),
		"Map(String, String)",
		"Enum8('hello'=1,'world'=2)",
		"Enum16('hello'=-1,'world'=10)",
		"IntervalSecond",
		"IntervalMinute",
		ColumnType(IntervalHour.String()),
		ColumnTypeNothing,
		"Nullable(Nothing)",
		"Array(Nothing)",
		ColumnTypeUUID,
		ColumnTypeArray.Sub(ColumnTypeUUID),
		ColumnTypeNullable.Sub(ColumnTypeUUID),
		ColumnTypeDecimal,
		ColumnTypeDecimal32,
		ColumnTypeDecimal64,
		ColumnTypeDecimal128,
		ColumnTypeDecimal256,
		"Decimal(2)",
		"Decimal(20, 2)",
		"Decimal32(1)",
		"Decimal64(2)",
		"Decimal128(3)",
		"Decimal256(4)",
		"Array(Nullable(Int8))",
		"Nullable(DateTime64(3))",
		"Variant(Int64, String)",
		"Variant(Array(Int8), DateTime('Europe/Berlin'), Enum8('a' = 1, 'b' = 2), LowCardinality(String), Map(String, String))",
		"Array(Variant(Int64, String))",
	} {
		r := AutoResult("foo")
		require.NoError(t, r.Data.(Inferable).Infer(columnType))
		require.Equal(t, columnType, r.Data.Type())
		r.Data.Reset()
		require.Equal(t, 0, r.Data.Rows())
	}
}

func TestColAuto_Variant(t *testing.T) {
	var c ColAuto
	require.NoError(t, c.Infer("Variant(Int64, String)"))

	v, ok := c.Data.(*ColVariant)
	require.True(t, ok, "%T", c.Data)
	require.Len(t, v.Elements, 2)
	require.IsType(t, new(ColInt64), v.Elements[0])
	require.IsType(t, new(ColStr), v.Elements[1])

	data := testVariantInt64Str()
	r := NewReader(bytes.NewReader(encodeVariant(data)))
	require.NoError(t, v.DecodeState(r))
	require.NoError(t, v.DecodeColumn(r, data.Rows()))
	requireVariantInt64Str(t, v)

	t.Run("Error", func(t *testing.T) {
		var c ColAuto
		require.Error(t, c.Infer("Variant(Int64, NoSuchType)"))
	})
}

func TestColAuto_State(t *testing.T) {
	roundTrip := func(t *testing.T, data Column) Column {
		t.Helper()

		var buf Buffer
		blk := Block{Columns: 1, Rows: data.Rows()}
		require.NoError(t, blk.EncodeRawBlock(&buf, Version, []InputColumn{{Name: "c", Data: data}}))

		// Trailing marker catches unconsumed bytes and desync.
		buf.PutString("end")

		res := Results{AutoResult("c")}
		r := buf.Reader()

		var dec Block
		require.NoError(t, dec.DecodeRawBlock(r, Version, res))
		require.Equal(t, data.Rows(), dec.Rows)

		end, err := r.Str()
		require.NoError(t, err)
		require.Equal(t, "end", end)

		auto, ok := res[0].Data.(*ColAuto)
		require.True(t, ok, "%T", res[0].Data)
		require.Equal(t, data.Type(), auto.Type())

		return auto.Data
	}

	t.Run("Variant", func(t *testing.T) {
		got := roundTrip(t, testVariantInt64Str())

		v, ok := got.(*ColVariant)
		require.True(t, ok, "%T", got)
		requireVariantInt64Str(t, v)
	})
	t.Run("LowCardinality", func(t *testing.T) {
		vals := []string{"foo", "bar", "foo", "baz"}
		data := new(ColStr).LowCardinality()
		data.AppendArr(vals)

		got := roundTrip(t, data)

		lc, ok := got.(*ColLowCardinality[string])
		require.True(t, ok, "%T", got)
		require.Equal(t, len(vals), lc.Rows())
		for i, s := range vals {
			require.Equal(t, s, lc.Row(i))
		}
	})
	t.Run("ArrayLowCardinality", func(t *testing.T) {
		vals := [][]string{{"foo", "bar"}, {}, {"foo"}}
		data := new(ColStr).LowCardinality().Array()
		data.AppendArr(vals)

		got := roundTrip(t, data)

		arr, ok := got.(*ColArr[string])
		require.True(t, ok, "%T", got)
		require.Equal(t, len(vals), arr.Rows())
		require.Equal(t, []string{"foo", "bar"}, arr.Row(0))
		require.Empty(t, arr.Row(1))
		require.Equal(t, []string{"foo"}, arr.Row(2))
	})
	t.Run("Input", func(t *testing.T) {
		vals := []string{"foo", "bar", "foo"}

		concrete := new(ColStr).LowCardinality()
		concrete.AppendArr(vals)

		var auto ColAuto
		require.NoError(t, auto.Infer("LowCardinality(String)"))
		auto.Data.(*ColLowCardinality[string]).AppendArr(vals)

		encode := func(data Column) []byte {
			var buf Buffer
			blk := Block{Columns: 1, Rows: data.Rows()}
			require.NoError(t, blk.EncodeRawBlock(&buf, Version, []InputColumn{{Name: "c", Data: data}}))

			return buf.Buf
		}

		require.Equal(t, encode(concrete), encode(&auto))
	})
}
