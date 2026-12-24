package proto

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestColDateTime64Overflow(t *testing.T) {
	encode := func(col ColInput) error {
		block := Block{Columns: 1, Rows: col.Rows()}
		return block.EncodeRawBlock(new(Buffer), 0, []InputColumn{{Name: "ts", Data: col}})
	}

	for p := Precision(1); p <= PrecisionMax; p++ {
		t.Run(p.Duration().String(), func(t *testing.T) {
			scale := p.Scale()
			ticks := int64(time.Second) / scale
			minTime := time.Unix(math.MinInt64/ticks, (math.MinInt64%ticks)*scale)
			maxTime := time.Unix(math.MaxInt64/ticks, (math.MaxInt64%ticks)*scale+scale-1)

			col := new(ColDateTime64).WithPrecision(p)
			col.AppendArr([]time.Time{minTime, maxTime, {}})
			require.NoError(t, encode(col))

			col.Append(maxTime.Add(time.Nanosecond))
			require.ErrorContains(t, encode(col), "overflow")
			col.Reset()
			col.AppendArr([]time.Time{minTime.Add(-time.Nanosecond), time.Unix(0, 0)})
			require.ErrorContains(t, encode(col), "overflow")
			col.Reset()
			col.AppendRaw(math.MaxInt64)
			require.NoError(t, encode(col))
		})
	}

	seconds := new(ColDateTime64).WithPrecision(PrecisionSecond)
	seconds.Append(time.Unix(math.MaxInt64, 0))
	seconds.Append(time.Unix(math.MinInt64, 0))
	require.NoError(t, encode(seconds))

	outside := time.Date(2263, 1, 1, 0, 0, 0, 0, time.UTC)
	nullable := new(ColDateTime64).WithPrecision(PrecisionNano).Nullable()
	nullable.Append(Null[time.Time]())
	require.NoError(t, encode(nullable))
	nullable.Append(NewNullable(outside))
	require.ErrorContains(t, encode(nullable), "overflow")

	array := new(ColDateTime64).WithPrecision(PrecisionNano).Array()
	array.Append([]time.Time{outside})
	require.ErrorContains(t, encode(array), "overflow")
}
