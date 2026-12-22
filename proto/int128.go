package proto

import (
	"encoding/binary"
	"math"
)

// Int128 represents Int128 type.
type Int128 struct {
	Low  uint64 // first 64 bits
	High uint64 // last 64 bits
}

// IsInt reports whether i fits in an int.
func (i Int128) IsInt() bool {
	return Int128FromInt(int(i.Low)) == i
}

// Int returns i as an int, or math.MaxInt if it does not fit.
// Use IsInt to distinguish overflow from math.MaxInt.
func (i Int128) Int() int {
	if !i.IsInt() {
		return math.MaxInt
	}
	return int(i.Low)
}

// IsUInt64 reports whether i fits in a uint64.
func (i Int128) IsUInt64() bool {
	return i.High == 0
}

// UInt64 returns i as a uint64, or math.MaxUint64 if it does not fit.
// Use IsUInt64 to distinguish overflow from math.MaxUint64.
func (i Int128) UInt64() uint64 {
	if !i.IsUInt64() {
		return math.MaxUint64
	}
	return i.Low
}

// Int128FromInt creates new Int128 from int.
func Int128FromInt(v int) Int128 {
	var hi uint64
	if v < 0 {
		hi = math.MaxUint64
	}
	return Int128{
		High: hi,
		Low:  uint64(v),
	}
}

// Int128FromUInt64 creates new Int128 from uint64.
func Int128FromUInt64(v uint64) Int128 {
	return Int128(UInt128FromUInt64(v))
}

// UInt128 represents UInt128 type.
type UInt128 struct {
	Low  uint64 // first 64 bits
	High uint64 // last 64 bits
}

// IsUInt64 reports whether i fits in a uint64.
func (i UInt128) IsUInt64() bool {
	return i.High == 0
}

// UInt64 returns i as a uint64, or math.MaxUint64 if it does not fit.
// Use IsUInt64 to distinguish overflow from math.MaxUint64.
func (i UInt128) UInt64() uint64 {
	if !i.IsUInt64() {
		return math.MaxUint64
	}
	return i.Low
}

// IsInt reports whether i fits in an int.
func (i UInt128) IsInt() bool {
	return i.High == 0 && i.Low <= math.MaxInt
}

// Int returns i as an int, or math.MaxInt if it does not fit.
// Use IsInt to distinguish overflow from math.MaxInt.
func (i UInt128) Int() int {
	if !i.IsInt() {
		return math.MaxInt
	}
	return int(i.Low)
}

// UInt128FromInt creates new UInt128 from int.
func UInt128FromInt(v int) UInt128 {
	return UInt128(Int128FromInt(v))
}

// UInt128FromUInt64 creates new UInt128 from uint64.
func UInt128FromUInt64(v uint64) UInt128 {
	return UInt128{Low: v}
}

func binUInt128(b []byte) UInt128 {
	_ = b[:128/8] // bounds check hint to compiler; see golang.org/issue/14808
	return UInt128{
		Low:  binary.LittleEndian.Uint64(b[0 : 64/8]),
		High: binary.LittleEndian.Uint64(b[64/8 : 128/8]),
	}
}

func binPutUInt128(b []byte, v UInt128) {
	binary.LittleEndian.PutUint64(b[64/8:128/8], v.High)
	binary.LittleEndian.PutUint64(b[0:64/8], v.Low)
}
