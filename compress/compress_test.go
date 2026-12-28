package compress

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/go-faster/city"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/internal/gold"
)

func TestMain(m *testing.M) {
	// Explicitly registering flags for golden files.
	gold.Init()

	os.Exit(m.Run())
}

func TestCompress(t *testing.T) {
	data := []byte(strings.Repeat("Hello!\n", 25))
	gold.Bytes(t, data, "data_raw")

	for i := range MethodValues() {
		m := MethodValues()[i]
		t.Run(m.String(), func(t *testing.T) {
			w := NewWriter(LevelZero, m)
			require.NoError(t, w.Compress(data))

			gold.Bytes(t, w.Data, "data_compressed_"+strings.ToLower(m.String()))

			br := bytes.NewReader(nil)
			r := NewReader(br)
			out := make([]byte, len(data))

			for i := 0; i < 10; i++ {
				br.Reset(w.Data)
				_, err := io.ReadFull(r, out)
				require.NoError(t, err)
				require.Equal(t, data, out)
			}

			t.Run("NoShortRead", func(t *testing.T) {
				for i := 0; i < len(w.Data); i++ {
					b := w.Data[:i]
					r := NewReader(bytes.NewReader(b))
					_, err := io.ReadFull(r, out)
					require.Error(t, err)
				}
			})
			t.Run("CheckHash", func(t *testing.T) {
				// Corrupt bytes of data or checksum.
				var ref city.U128
				for i := 0; i < len(w.Data); i++ {
					b := append([]byte{}, w.Data...) // clone
					b[i]++
					r := NewReader(bytes.NewReader(b))
					_, err := io.ReadFull(r, out)
					require.Error(t, err)
					if i > headerSize {
						var badData *CorruptedDataErr
						require.ErrorAs(t, err, &badData)
						if ref.High == 0 && ref.Low == 0 {
							// Pick first reference.
							ref = badData.Reference
						}
						require.Equal(t, FormatU128(ref), FormatU128(badData.Reference))
						require.Equal(t, ref, badData.Reference)
					}
				}
			})
		})
	}
}

// requireBlocks checks the blocks that a Writer with method m wrote to data:
// the header and the data size of each block, and that the blocks decompress to want and nothing more.
func requireBlocks(t *testing.T, m Method, data, want []byte) {
	t.Helper()

	var sizes []int
	for b := data; len(b) > 0; {
		require.GreaterOrEqual(t, len(b), headerSize)
		require.Equal(t, byte(methodTable[m]), b[hMethod])
		rawSize := int(binary.LittleEndian.Uint32(b[hRawSize:]))
		require.GreaterOrEqual(t, rawSize, compressHeaderSize)
		require.LessOrEqual(t, checksumSize+rawSize, len(b))
		sizes = append(sizes, int(binary.LittleEndian.Uint32(b[hDataSize:])))
		b = b[checksumSize+rawSize:]
	}
	wantSizes := []int{0}
	if len(want) > 0 {
		wantSizes = nil
		for n := len(want); n > 0; n -= maxCompressBlockSize {
			wantSizes = append(wantSizes, min(n, maxCompressBlockSize))
		}
	}
	require.Equal(t, wantSizes, sizes)

	br := bytes.NewReader(data)
	r := NewReader(br)
	got := make([]byte, maxCompressBlockSize)
	for rest := want; len(rest) > 0; {
		n := min(len(rest), len(got))
		_, err := io.ReadFull(r, got[:n])
		require.NoError(t, err)
		require.True(t, bytes.Equal(rest[:n], got[:n]))
		rest = rest[n:]
	}
	for {
		n, err := r.Read(got)
		require.Zero(t, n)
		if err != nil {
			require.ErrorIs(t, err, io.EOF)
			break
		}
	}
	require.Zero(t, br.Len())
}

func TestCompressBlockSize(t *testing.T) {
	// The server rejects a compressed block of more than 256 MiB of data.
	const size = 260*1024*1024 + 100
	inputs := []struct {
		name string
		data []byte
	}{
		{name: "Random", data: randData(size)},
		{name: "Compressible", data: bytes.Repeat([]byte("ClickHouse"), size/10)},
	}
	// The same Writer compresses all sizes, so a call must not keep data of the call before it.
	sizes := []int{size, 0, 100, maxCompressBlockSize, 2 * maxCompressBlockSize, 3*maxCompressBlockSize + 1}

	for _, m := range MethodValues() {
		t.Run(m.String(), func(t *testing.T) {
			w := NewWriter(LevelZero, m)
			for _, in := range inputs {
				for _, n := range sizes {
					require.NoError(t, w.Compress(in.data[:n]), "%s, %d bytes", in.name, n)
					requireBlocks(t, m, w.Data, in.data[:n])
				}
			}
		})
	}
}

func BenchmarkWriter_Compress(b *testing.B) {
	// Highly compressible data.
	data := bytes.Repeat([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, 1800)

	for i := range MethodValues() {
		m := MethodValues()[i]
		b.Run(m.String(), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))

			w := NewWriter(LevelZero, m)

			// First round to warmup.
			if err := w.Compress(data); err != nil {
				b.Fatal(err)
			}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := w.Compress(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func randData(n int) []byte {
	s := rand.NewSource(10)
	r := rand.New(s)
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		panic(err)
	}
	return buf
}

func BenchmarkReader_Read(b *testing.B) {
	// Not compressible data.
	data := randData(1024 * 20)

	for i := range MethodValues() {
		m := MethodValues()[i]
		b.Run(m.String(), func(b *testing.B) {
			w := NewWriter(LevelZero, m)
			if err := w.Compress(data); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(w.Data)))

			out := make([]byte, len(data))

			br := bytes.NewReader(nil)
			r := NewReader(br)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				br.Reset(w.Data)
				if _, err := io.ReadFull(r, out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
