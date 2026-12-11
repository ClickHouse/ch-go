package proto

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDateTime64_Time(t *testing.T) {
	for _, p := range []Precision{
		PrecisionSecond,
		1,
		PrecisionMilli,
		PrecisionMicro,
		PrecisionNano,
		8,
	} {
		t.Run(p.Duration().String(), func(t *testing.T) {
			for _, v := range []time.Time{
				time.Unix(0, 0).UTC(), // zero time
				time.Unix(1546290000, 0).UTC(),
			} {
				d := ToDateTime64(v, p)
				vt := d.Time(p)
				assert.Equal(t, ToDateTime64(v, p), d)
				assert.Equal(t, v.Unix(), vt.Unix())
				assert.True(t, p.Valid())
			}
		})

		t.Run("Zero_"+p.Duration().String(), func(t *testing.T) {
			t1 := time.Time{}
			t2 := time.Unix(0, 0).UTC()
			d1 := ToDateTime64(t1, p)
			d2 := ToDateTime64(t2, p)
			vt1 := d1.Time(p)
			vt2 := d2.Time(p)

			assert.True(t, t1.IsZero())
			assert.False(t, t2.IsZero())
			assert.Equal(t, d1, d2)
			assert.Equal(t, vt1.Unix(), int64(0))
			assert.Equal(t, vt2.Unix(), int64(0))
		})
	}
	t.Run("OutsideNanosecondRange", func(t *testing.T) {
		for _, tt := range []struct {
			p     Precision
			ticks DateTime64
			time  string
		}{
			{PrecisionSecond, -62135510400, "0001-01-02T00:00:00Z"},
			{PrecisionSecond, 10413791999, "2299-12-31T23:59:59Z"},
			{PrecisionMilli, 253402300799999, "9999-12-31T23:59:59.999Z"},
			{PrecisionMilli, 9223372800000, "2262-04-12T00:00:00Z"},
			{PrecisionMilli, 10413791999999, "2299-12-31T23:59:59.999Z"},
			{PrecisionMilli, -10000000000000, "1653-02-10T06:13:20Z"},
			{PrecisionMilli, -10000000000001, "1653-02-10T06:13:19.999Z"},
			{PrecisionMicro, 10413791999999999, "2299-12-31T23:59:59.999999Z"},
			{8, 1041379199999999999, "2299-12-31T23:59:59.99999999Z"},
			{8, 9223372036854775807, "4892-10-07T21:52:48.54775807Z"},
			{PrecisionNano, -1, "1969-12-31T23:59:59.999999999Z"},
		} {
			want, err := time.Parse(time.RFC3339Nano, tt.time)
			assert.NoError(t, err)
			assert.Equal(t, want, tt.ticks.Time(tt.p).UTC(), "%d at precision %d", tt.ticks, tt.p)
			assert.Equal(t, tt.ticks, ToDateTime64(want, tt.p), "%s at precision %d", tt.time, tt.p)
		}
	})
	t.Run("Duration", func(t *testing.T) {
		assert.Equal(t, time.Second, PrecisionSecond.Duration(), "sec")
		assert.Equal(t, time.Nanosecond, PrecisionNano.Duration(), "ns")
	})
}
