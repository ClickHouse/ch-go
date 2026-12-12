package proto

import (
	"bytes"
	"io"
	"math"
	"runtime"
	"strings"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"
)

// strStep is the step of the growing read in StrRaw, 1 MiB.
const strStep = 1 << 20

// allocated returns the heap memory in bytes that f allocates.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// strWithLen returns the wire format of a string with the given length prefix
// followed by data, which can be shorter than the length.
func strWithLen(n uint64, data string) []byte {
	var b Buffer
	b.PutUVarInt(n)
	b.Buf = append(b.Buf, data...)
	return b.Buf
}

// hugeStringLens returns length prefixes that are larger than the short
// payloads used in the tests, and that also fit in int on this architecture.
//
// Reader.Int converts a uint64 to int. On 32-bit, a length that does not fit
// in int wraps: 1<<31 becomes a negative size, and 1<<40 becomes 0 and is
// accepted as an empty string. Those values are only included on 64-bit.
func hugeStringLens() []uint64 {
	out := []uint64{1 << 21, 1 << 28, 1 << 30, uint64(math.MaxInt)}
	if math.MaxInt > math.MaxInt32 {
		out = append(out, 1<<31, 1<<41, 1<<62, math.MaxInt64)
	}
	return out
}

// The length of a string comes from the stream. A length that is larger than
// the data that follows must fail with an I/O error without allocating the
// length first.
func TestReader_StrRaw_LengthLargerThanData(t *testing.T) {
	for _, n := range hugeStringLens() {
		for _, data := range []string{"", "ab"} {
			r := NewReader(bytes.NewReader(strWithLen(n, data)))

			var err error
			got := allocated(func() {
				_, err = r.StrRaw()
			})
			require.Error(t, err, "len %d, data %q", n, data)
			if data == "" {
				require.ErrorIs(t, err, io.EOF)
			} else {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			}
			require.Less(t, got, uint64(8<<20), "len %d, data %q allocated %d bytes", n, data, got)
		}
	}
}

func TestReader_Str_LengthLargerThanData(t *testing.T) {
	// 1<<21 fits in int on 32-bit and 64-bit. 1<<40 does not: on 32-bit it
	// wraps to 0 and is accepted as an empty string.
	for _, n := range []uint64{1 << 21, uint64(math.MaxInt)} {
		r := NewReader(bytes.NewReader(strWithLen(n, "abc")))
		_, err := r.Str()
		require.Error(t, err, "len %d", n)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "len %d", n)

		r = NewReader(bytes.NewReader(strWithLen(n, "abc")))
		_, err = r.StrBytes()
		require.Error(t, err, "len %d", n)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "len %d", n)
	}
}

// Strings around and above the step of the growing read must be read as is.
func TestReader_Str_Large(t *testing.T) {
	sizes := []int{
		0, 1, 127, 128,
		strStep - 1, strStep, strStep + 1,
		2*strStep - 1, 2 * strStep, 2*strStep + 1,
		3*strStep + 7,
		5*strStep + 13,
	}
	var values []string
	for i, n := range sizes {
		values = append(values, strings.Repeat(string(rune('a'+i)), n))
	}

	var b Buffer
	for _, v := range values {
		b.PutString(v)
	}

	t.Run("Str", func(t *testing.T) {
		// One reader decodes all strings, so the internal buffer is reused
		// for smaller and larger strings.
		r := NewReader(bytes.NewReader(b.Buf))
		for i, want := range values {
			got, err := r.Str()
			require.NoError(t, err, "string %d", i)
			require.Equal(t, want, got, "string %d (len %d)", i, len(want))
		}
		_, err := r.Str()
		require.ErrorIs(t, err, io.EOF)
	})
	t.Run("StrBytes", func(t *testing.T) {
		r := NewReader(bytes.NewReader(b.Buf))
		for i, want := range values {
			got, err := r.StrBytes()
			require.NoError(t, err, "string %d", i)
			require.Equal(t, want, string(got), "string %d (len %d)", i, len(want))
		}
	})
	t.Run("Truncated", func(t *testing.T) {
		for _, n := range sizes[1:] {
			var enc Buffer
			enc.PutString(strings.Repeat("x", n))
			r := NewReader(bytes.NewReader(enc.Buf[:len(enc.Buf)-1]))
			_, err := r.Str()
			require.Error(t, err, "len %d", n)
			require.True(t, errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF), "len %d: %v", n, err)
		}
	})
}

// A String column with a length that is larger than the data must fail without
// allocating the length.
func TestColStr_DecodeColumn_LengthLargerThanData(t *testing.T) {
	for _, n := range hugeStringLens() {
		for _, prefix := range []string{"", "\x03abc"} {
			rows := 1
			if prefix != "" {
				rows = 2
			}
			r := NewReader(bytes.NewReader(append([]byte(prefix), strWithLen(n, "ab")...)))

			var (
				col ColStr
				err error
			)
			got := allocated(func() {
				err = col.DecodeColumn(r, rows)
			})
			require.Error(t, err, "len %d", n)
			// With the first row, the length is larger than the data. With
			// the second row, the sum of the lengths can also overflow.
			require.True(t,
				errors.Is(err, io.ErrUnexpectedEOF) || strings.Contains(err.Error(), "too big"),
				"len %d: %v", n, err,
			)
			require.Less(t, got, uint64(8<<20), "len %d allocated %d bytes", n, got)
		}
	}
}

// The sum of the lengths must not overflow the buffer offset.
func TestColStr_DecodeColumn_LengthOverflow(t *testing.T) {
	var b Buffer
	b.PutString(strings.Repeat("a", 200))
	// math.MaxInt fits in int on this architecture, so the overflow
	// check in DecodeColumn is reached instead of a wrapped length.
	b.PutUVarInt(uint64(math.MaxInt))

	var col ColStr
	err := col.DecodeColumn(NewReader(bytes.NewReader(b.Buf)), 2)
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF)
	require.Contains(t, err.Error(), "too big")
}

func TestColStr_DecodeColumn_Large(t *testing.T) {
	// Mix of small and large strings in one block, so both the batch and the
	// growing allocation are used.
	var want []string
	for i, n := range []int{
		3, 200, strStep + 5, 0, 129, 3 * strStep, 1, 127, 128,
		2*strStep + 1, 5,
	} {
		want = append(want, strings.Repeat(string(rune('a'+i)), n))
	}
	var enc ColStr
	for _, v := range want {
		enc.Append(v)
	}
	var b Buffer
	enc.EncodeColumn(&b)

	// Decode twice into the same column to cover buffer reuse.
	var dec ColStr
	for pass := 0; pass < 2; pass++ {
		require.NoError(t, dec.DecodeColumn(NewReader(bytes.NewReader(b.Buf)), len(want)), "pass %d", pass)
		require.Equal(t, len(want), dec.Rows())
		for i, v := range want {
			require.Equal(t, v, dec.Row(i), "pass %d row %d", pass, i)
		}
	}
}
