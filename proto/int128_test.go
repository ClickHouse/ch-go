package proto

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestInt128_Int(t *testing.T) {
	for _, x := range []int{
		math.MinInt,
		-1000,
		0,
		1,
		10,
		42,
		12345,
		math.MaxInt,
	} {
		assert.Equal(t, x, Int128FromInt(x).Int())
	}
	assert.Equal(t, math.MaxInt, Int128{High: 1}.Int())
}

func TestInt128_UInt64(t *testing.T) {
	for _, x := range []uint64{
		0,
		1,
		10,
		42,
		12345,
		math.MaxUint64,
	} {
		assert.Equal(t, x, Int128FromUInt64(x).UInt64())
	}
	assert.Equal(t, uint64(math.MaxUint64), Int128FromInt(-1).UInt64())
	assert.Equal(t, uint64(math.MaxUint64), Int128{High: 1}.UInt64())
}

func TestUInt128_Int(t *testing.T) {
	for _, x := range []int{
		0,
		1,
		10,
		42,
		12345,
		math.MaxInt,
	} {
		assert.Equal(t, x, UInt128FromInt(x).Int())
	}
	assert.Equal(t, math.MaxInt, UInt128{High: 1}.Int())
}

func TestUInt128_UInt64(t *testing.T) {
	for _, x := range []uint64{
		0,
		1,
		10,
		42,
		12345,
		math.MaxUint64,
	} {
		assert.Equal(t, x, UInt128FromUInt64(x).UInt64())
	}
	assert.Equal(t, uint64(math.MaxUint64), UInt128FromInt(-1).UInt64())
	assert.Equal(t, uint64(math.MaxUint64), UInt128{High: 1}.UInt64())
}

func TestInt128Narrowing(t *testing.T) {
	negative := Int128{High: math.MaxUint64, Low: 5} // -2^64 + 5
	assert.Equal(t, math.MaxInt, negative.Int())
	assert.Equal(t, uint64(math.MaxUint64), negative.UInt64())
	assert.Equal(t, math.MaxInt, UInt128{Low: uint64(math.MaxInt) + 1}.Int())
}

func TestInt128ConversionBounds(t *testing.T) {
	assert.True(t, Int128FromInt(math.MinInt).IsInt())
	assert.True(t, Int128FromInt(math.MaxInt).IsInt())
	assert.True(t, UInt128FromInt(math.MaxInt).IsInt())

	belowMin := Int128FromInt(math.MinInt)
	belowMin.Low--
	for _, v := range []Int128{
		belowMin,
		{High: math.MaxUint64, Low: 5}, // -2^64 + 5
		{Low: uint64(math.MaxInt) + 1},
		{Low: math.MaxUint64},
		{High: 1, Low: 5},
	} {
		assert.False(t, v.IsInt())
		assert.Equal(t, math.MaxInt, v.Int())
	}
	for _, v := range []UInt128{
		{Low: uint64(math.MaxInt) + 1},
		{Low: math.MaxUint64},
		{High: 1, Low: 5},
	} {
		assert.False(t, v.IsInt())
		assert.Equal(t, math.MaxInt, v.Int())
	}
}

func TestInt128UInt64ConversionBounds(t *testing.T) {
	const maxUint64 = uint64(math.MaxUint64)
	assert.True(t, Int128FromUInt64(maxUint64).IsUInt64())
	assert.True(t, UInt128FromUInt64(maxUint64).IsUInt64())
	assert.False(t, UInt128{High: 1}.IsUInt64())
	for _, v := range []Int128{
		Int128FromInt(-1),
		Int128FromInt(-2),
		{High: math.MaxUint64, Low: 5},
		{High: 1, Low: 5},
	} {
		assert.False(t, v.IsUInt64())
		assert.Equal(t, maxUint64, v.UInt64())
	}
}
