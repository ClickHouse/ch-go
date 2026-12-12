package proto

import (
	"time"
)

// Precision of DateTime64 and Time64.
//
// Tick size (precision): 10^(-precision) seconds.
// Valid range: [0:9].
type Precision byte

// Duration returns duration of single tick for precision.
func (p Precision) Duration() time.Duration {
	return time.Nanosecond * time.Duration(p.Scale())
}

// Valid reports whether precision is valid.
func (p Precision) Valid() bool {
	return p <= PrecisionMax
}

// ticksPerSecond is the number of ticks in one second. DateTime64 converts
// through seconds and ticks, not nanoseconds: an int64 count of nanoseconds
// holds only 1677-09-21 to 2262-04-11, and DateTime64 with precision below 9
// holds times outside that range.
func (p Precision) ticksPerSecond() int64 {
	return 1e9 / p.Scale()
}

func (p Precision) Scale() int64 {
	d := int64(1)
	for i := PrecisionNano; i > p; i-- {
		d *= 10
	}
	return d
}

const (
	// PrecisionSecond is one second precision.
	PrecisionSecond Precision = 0
	// PrecisionMilli is millisecond precision.
	PrecisionMilli Precision = 3
	// PrecisionMicro is microsecond precision.
	PrecisionMicro Precision = 6
	// PrecisionNano is nanosecond precision.
	PrecisionNano Precision = 9

	// PrecisionMax is maximum precision (nanosecond).
	PrecisionMax = PrecisionNano
)

// DateTime64 represents DateTime64 type.
//
// See https://clickhouse.com/docs/en/sql-reference/data-types/datetime64/.
type DateTime64 int64

// ToDateTime64 converts time.Time to DateTime64.
func ToDateTime64(t time.Time, p Precision) DateTime64 {
	if t.IsZero() {
		return 0
	}
	return DateTime64(t.Unix()*p.ticksPerSecond() + int64(t.Nanosecond())/p.Scale())
}

// Time returns DateTime64 as time.Time.
func (d DateTime64) Time(p Precision) time.Time {
	ticks := p.ticksPerSecond()
	return time.Unix(int64(d)/ticks, int64(d)%ticks*p.Scale())
}
